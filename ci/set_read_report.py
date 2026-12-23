# SPDX-License-Identifier: BUSL-1.1
"""Locate latency from submission through read consumption on four local NVMe/TCP controllers."""
import argparse
from array import array
from bisect import bisect_left
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
import struct
import sys

from durable_report import check
from inbox_report import read, receipt, schedule
from live_stages import NS, BUDGET, REQUEST, SOCKET
from read_timing import index, match, POLL_SIZE, SAMPLE, TARGET_SIZE
import rate_report
from set_read_trial import schedule as cases, SYNC_SIZE

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/controller-reads"
PHASES = ("outbound", "target", "next_poll", "delivery", "consume")


def bounded(folder, name, limit):
    with gzip.open(folder/(name+".bin.gz"), "rb") as f:
        raw = f.read(limit+1)
    check(0 < len(raw) <= limit and not len(raw)%8, "short or oversized endpoint recording")
    return raw


def poll_times(raw):
    times = array("Q", raw)
    if sys.byteorder != "little":
        times.byteswap()
    check(times and times[0] > 0 and all(a <= b for a, b in zip(times, times[1:])), "disordered polls")
    return times


def link(x, queues, history, seen):
    owner = x[4]
    qid, cid, _, _, _, _, first, checks = x[25:]
    check(0 <= owner < 4 and 1 <= qid < 16 and x[2] == 1 and x[7], "invalid foreground read tag")
    interval = queues.get((16*owner+qid, cid), ())
    marks, held, after = match(interval, history, x[25:], seen)
    issue, begin, end, poll, callback = marks
    check(x[6] <= issue <= x[7] <= callback <= x[8] <= x[11], "read outside verified GET")
    before = bisect_left(history, begin, first, first+checks) - first
    check(before + after <= checks, "overlapping poll counts")
    return (*marks, x[8]), held, before, after


def summary(v):
    check(v and min(v) >= 0, "missing or negative intervals")
    return dict(ns=sum(v), p99_ns=sorted(v)[(99*len(v)-1)//100], late=sum(t >= BUDGET for t in v))


class Flushes:
    """Disjoint synchronous calls on a single target thread, in execution order."""

    def __init__(self, raw):
        version, count = struct.unpack_from("<QQ", raw)
        check(version == 1 and 0 < count and len(raw) == 16 + count * 48 <= SYNC_SIZE, "wrong sync size")
        self.starts, self.ends, self.destinations = [], [], []
        self.durations = [[] for _ in range(4)]
        previous = 0
        for queue, cid, enter, begin, end, leave in struct.iter_unpack("<6Q", memoryview(raw)[16:]):
            owner, qid = divmod(queue, 16)
            check(owner < 4 and qid and cid < 4096 and previous <= enter <= begin <= end <= leave,
                  "invalid FSYNC timing or controller")
            previous = leave
            self.starts.append(begin)
            self.ends.append(end)
            self.destinations.append(owner)
            self.durations[owner].append(end-begin)
        self.outbound = self.target = self.other = self.any = self.cross = self.below = 0
        self.at_deadline = self.other_deadline = self.crossings = 0

    def account(self, owner, issue, begin, end, deadline):
        # Split a covering call exactly at the READ execution boundary.
        # Durations are summed per foreground request, not per wall second.
        overlap = other = 0
        self.crossings += issue < deadline <= end
        for i in range(bisect_left(self.ends, issue), len(self.starts)):
            if self.starts[i] >= end:
                break
            a, b = max(issue, self.starts[i]), min(end, self.ends[i])
            self.outbound += max(0, min(begin, b)-a)
            self.target += max(0, b-max(begin, a))
            overlap += b-a
            if self.destinations[i] != owner:
                other += b-a
                self.other_deadline += a < deadline <= b
            self.at_deadline += a < deadline <= b
        check(0 <= other <= overlap <= end-issue, "overlapping file flushes")
        self.other += other
        self.any += overlap > 0
        self.cross += other > 0
        self.below += end-issue >= BUDGET and end-issue-overlap < BUDGET

    def result(self):
        return dict(per_owner=[len(v) for v in self.durations], calls=summary([t for v in self.durations for t in v]),
                    overlapping=self.any, foreign=self.cross, foreign_ns=self.other,
                    outbound_ns=self.outbound, target_ns=self.target, below=self.below, deadline=self.at_deadline,
                    other_deadline=self.other_deadline, crossings=self.crossings)


def collect(folder, case, plan, trial):
    profile = rate_report.replay(folder)
    commands = case.seconds * case.rate
    full = read(folder, "endpoints.bin.gz", SAMPLE.size * commands)
    client = read(folder, "sockets.bin.gz", 8 + SOCKET.size * commands)
    origin, = struct.unpack_from("<q", client)
    check(sha256(client).hexdigest() == profile["client_sha256"] and
          sha256(b"".join(REQUEST.pack(*x[:19]) for x in SAMPLE.iter_unpack(full))).hexdigest()
          == profile["server_sha256"], "different socket or server recording")
    records = {(x[0]-1, x[1]): x for x in SAMPLE.iter_unpack(full)}
    check(len(records) == commands, "duplicate socket sequence")
    raw = bounded(folder, "target", TARGET_SIZE)
    queues, started, complete = index(raw, case.recording.endswith("delay"), set_pages=trial["pages_per_owner"])
    hashes = dict(target=sha256(raw).hexdigest(), endpoints=sha256(full).hexdigest())
    flushes = None
    if case.recording.startswith("sync"):
        raw = bounded(folder, "sync", SYNC_SIZE)
        hashes["sync"] = sha256(raw).hexdigest()
        flushes = Flushes(raw)
    polls = []
    for i in range(4):
        raw = bounded(folder, f"polls{i}", POLL_SIZE-8)
        hashes[f"polls{i}"] = sha256(raw).hexdigest()
        polls.append(poll_times(raw))
    seen, delayed = set(), 0
    owners = [0]*4
    crossing = Counter()
    spans = {k: [] for k in (*PHASES, "through_target", "after_target", "command", "observed")}
    outbound_polled = outbound_ten = before_count = after_count = 0
    for slot, (sock, seq, owner, write) in enumerate(schedule(plan)):
        x = records.pop((sock, seq))
        check(x[24] == 1 and x[4] == owner and x[2] == 1+write, "incomplete or misrouted request")
        if write or not x[7]:
            check(not any(x[25:]), "unexpected command tag")
            continue
        marks, held, before, after = link(x, queues, polls[owner], seen)
        issue, begin, end, poll, callback, consumed = marks
        delayed += held
        owners[owner] += 1
        before_count += before
        after_count += after
        outbound_polled += begin-issue >= BUDGET and before > 0
        outbound_ten += begin-issue >= BUDGET and before >= 10
        for k, a, b in zip(PHASES, marks, marks[1:]):
            spans[k].append(b-a)
        spans["through_target"].append(end-issue)
        spans["after_target"].append(consumed-end)
        spans["command"].append(consumed-issue)
        spans["observed"].append(consumed-x[7])
        # The server stamps 'submitted' after returning from the submit
        # function. Only split deadline crossings inside that original span.
        deadline = origin + slot*NS//case.rate + BUDGET
        if flushes:
            flushes.account(owner, issue, begin, end, deadline)
        if x[7] < deadline <= consumed:
            crossing[next(k for k, b in zip(PHASES, marks[1:]) if b >= deadline)] += 1
    check(not records and sum(owners) == len(seen), "incomplete join")
    return dict(profile=profile, hashes=hashes, reads=owners, started=started, complete=complete,
                flushes=flushes.result() if flushes else None,
                delayed=delayed, before=before_count, after=after_count,
                outbound_polled=outbound_polled, outbound_ten=outbound_ten,
                crossing=dict(crossing), stages={k: summary(v) for k, v in spans.items()})

def validate(folder, case, plan, row, trial, d):
    rate_report.validate(folder, case, plan, row, trial, d["profile"])
    n = sum(d["reads"])
    check(len(d["reads"]) == 4 and min(d["reads"]) > 0 and n <= row["deadlines"]["gets"]
          and n <= d["complete"] <= d["started"] and 0 <= d["delayed"] <= d["started"]//256
          and bool(d["delayed"]) == case.recording.endswith("delay"), "missing reads or incorrect delay")
    s = d["stages"]
    for stats in s.values():
        check(0 <= stats["late"] <= n and 0 <= stats["p99_ns"] <= stats["ns"]
              and (stats["p99_ns"] < BUDGET) == (100*stats["late"] <= n), "invalid read summary")
    for total, children in (("command", ("through_target", "after_target", "observed")),
                            ("through_target", PHASES[:2]), ("after_target", PHASES[2:])):
        check(all(s[total][k] >= s[child][k] for child in children for k in ("p99_ns", "late")),
              "stage exceeds its enclosing interval")
    check(s["command"]["ns"] == sum(s[k]["ns"] for k in PHASES) ==
          s["through_target"]["ns"] + s["after_target"]["ns"]
          and s["through_target"]["ns"] == s["outbound"]["ns"] + s["target"]["ns"]
          and s["observed"]["ns"] <= s["command"]["ns"]
          and s["observed"]["late"] == d["profile"]["segments"]["data"]["late"]
          and 0 <= d["outbound_ten"] <= d["outbound_polled"] <= s["outbound"]["late"]
          and d["delayed"] <= s["target"]["late"] and set(d["crossing"]) <= set(PHASES)
          and sum(d["crossing"].values()) == d["profile"]["crossing"].get("data", 0),
          "unbalanced read stages or deadlines")
    f = d["flushes"]
    check(bool(f) == case.recording.startswith("sync"), "missing or unexpected flush timing")
    if f:
        check(len(f["per_owner"]) == 4 and all(v >= 2*(o["async_commits"]+o["ring_async_commits"])
              for v, o in zip(f["per_owner"], trial["owners"])) and
              0 <= f["calls"]["late"] <= sum(f["per_owner"]) and
              0 <= f["foreign"] <= f["overlapping"] <= n and 0 <= f["below"] <= s["through_target"]["late"]
              and 0 <= f["other_deadline"] <= min(f["foreign"], f["deadline"]) and
              f["deadline"] <= min(f["overlapping"], f["crossings"]) and f["crossings"] <= n
              and 0 <= f["target_ns"] <= s["target"]["ns"]
              and 0 <= f["outbound_ns"] <= s["outbound"]["ns"]
              and 0 <= f["foreign_ns"] <= f["target_ns"] + f["outbound_ns"],
              "inconsistent flush count or overlap")


def report(root, arms, replay=False):
    from set_read_trial import POLLERS
    from nvme_activity import queue_activity
    rows = []
    for case in arms:
        folder = root/case.name
        plan, row, stop = receipt(folder)
        trial = json.loads((folder/"verified.json").read_text())
        check(stop is None and "audit" in trial and trial["recording"] == case.recording and
              bool(trial["before"]["checkpoints"]) != case.no_clean, "wrong schedule or recovery")
        rate_report.validate_trial(case, plan, row, trial)
        r = dict(name=case.name, recording=case.recording, hashes=trial["hashes"], digest=row["digest"],
                 get_ns=row["get_p99_ns"], late=row["late_gets"], end=row["deadlines"]["final_backlog"],
                 checked=row["checked"], timely=sum(row["owner_counts"]["sets_in_window"]),
                 cold_bytes=sum(trial["recovery_bytes"]), written=sum(trial["controller_bytes"]))
        saved = folder/"path.json"
        if case.recording in POLLERS:
            check(trial["controller_bytes"] == trial["closed"]["bytes_written"], "different controller counters")
            r["activity"] = queue_activity(POLLERS[case.recording], trial["opening"], trial["closed"])
            check(r["activity"][2] >= 2*sum(o["async_commits"] + o["ring_async_commits"]
                                          for o in trial["owners"]), "missing durable barriers")
        if case.recording in POLLERS or case.recording == "plain":
            check(not saved.exists() and not any(folder.glob("*.bin.gz")), "unexpected tracing")
        else:
            d = collect(folder, case, plan, trial) if replay else json.loads(saved.read_text())
            validate(folder, case, plan, row, trial, d)
            if replay:
                if saved.exists():
                    check(d == json.loads(saved.read_text()), "changed read path summary")
                else:
                    with saved.open("x") as out:
                        json.dump(d, out, sort_keys=True)
                        out.write("\n")
            r.update({k: v for k, v in d.items() if k not in ("profile", "hashes")})
        rows.append(r)
    check(rows and all((r["hashes"], r["digest"]) == (rows[0]["hashes"], rows[0]["digest"]) for r in rows),
          "unmatched input images or workload")
    return rows


def table(rows):
    placement = "activity" in rows[0]
    extra = ["Mean device read µs", "Mean device write µs"] if placement else [
        "Reads", "To target µs", "Target µs", "Next poll µs", "Delivery µs", "Consume µs"]
    header = ["Run", "GET p99 ms", "Late GETs", "Unfinished", "Timely SETs", *extra]
    print("| " + " | ".join(header) + " |")
    print("|---|" + "---:|" * (len(header)-1))
    for r in rows:
        if placement:
            data = [f"{n:.1f}" for n in r["activity"][3:]]
        elif "reads" in r:
            data = [f'{sum(r["reads"]):,}', *[f'{r["stages"][k]["p99_ns"]/1000:.1f}' for k in PHASES]]
        else:
            data = ["—"] * len(extra)
        print(f'| {r["name"]} | {r["get_ns"]/1e6:.2f} | {r["late"]:,} | {r["end"]:,} | {r["timely"]:,} | '
              + " | ".join(data) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    cli.add_argument("--pilot", action="store_true")
    cli.add_argument("--fsync", action="store_true")
    cli.add_argument("--placement", action="store_true")
    cli.add_argument("--replay", action="store_true")
    cli.add_argument("--markdown", action="store_true")
    args = cli.parse_args()
    rows = report(args.root, cases(args.pilot, args.fsync, args.placement), args.replay)
    if args.markdown:
        table(rows)
    else:
        for row in rows:
            print(json.dumps(row, sort_keys=True))
