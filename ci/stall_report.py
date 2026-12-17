# SPDX-License-Identifier: BUSL-1.1
"""Join isolated client/server request traces without assuming synchronized clocks."""
import argparse
from dataclasses import dataclass
import json
from pathlib import Path

from durable_report import check


@dataclass(frozen=True)
class ClientRequest:
    lane: int
    seq: int
    op: str
    scheduled: int
    sent: int
    finish: int


@dataclass(frozen=True)
class Request(ClientRequest):
    admitted: int
    issued: int
    submitted: int
    data: int
    flush: int
    descriptor: int
    ready: int
    output: int

    def breakdown(self):
        # Do not infer a transport time from two machines' clocks.
        return dict(lane=self.lane, seq=self.seq, op=self.op, scheduled=self.scheduled,
                    dispatch=self.sent - self.scheduled, rtt=self.finish - self.sent,
                    queue=self.issued - self.admitted,
                    prepare=(self.submitted or self.ready) - self.issued,
                    data=self.data - self.submitted,
                    first_flush=self.flush - self.data if self.flush else 0,
                    descriptor=self.descriptor - self.flush,
                    final_flush=self.ready - self.descriptor if self.descriptor else 0,
                    decode=self.ready - self.data if self.data and not self.flush else 0,
                    send=self.output - self.ready, server=self.output - self.admitted)


def parse(client, server, *, grouped=False, capacity=False):
    lanes, gaps, end = {}, [], None
    gap_count = 0
    for line in server.splitlines():
        if line.startswith("SERVER "):
            _, lane, seq, op, *times = line.split()
            key = int(lane), int(seq)
            check(end is None and key not in lanes and len(times) == 8, "bad server record")
            lanes[key] = op, list(map(int, times))
        elif line.startswith("GAP "):
            _, a, b = line.split()
            a, b = int(a), int(b)
            check(end is None and b - a >= 250000 and (not gaps or gaps[-1][1] <= a), "poll gap")
            gaps.append((a, b))
        elif grouped and line.startswith("OWNER_") and " GAP " in line:
            gap_count += 1
        elif line.startswith("TRACE_END "):
            check(end is None, "duplicate trailer")
            end = list(map(int, line.split()[1:]))
    check(end == [len(lanes), len(gaps) + gap_count, 0], "missing, truncated or overflowing server trace")
    rows, stats = client_records(client, grouped=grouped, lanes=lanes, capacity=capacity)
    return rows, gaps, stats


def client_records(client, *, grouped=False, lanes=None, capacity=False):
    ops = ("GET", "SET", "REFUSED") if capacity else ("GET", "SET")
    summaries = ("keys=", "GET ", "SET ", "GET_SUM ", "SET_SUM ", "DISPATCH ", "LOAD ")
    if capacity:
        summaries += ("REFUSED ", "REFUSED_SUM ", "CAPACITY ")
    rows, stats = [], {}
    for line in client.splitlines():
        if line.startswith("CLIENT "):
            _, lane, seq, op, a, b, c = line.split()
            key = int(lane), int(seq)
            check(op in ops, "unknown request")
            if lanes is None:
                rows.append(ClientRequest(*key, op, int(a), int(b), int(c)))
            else:
                check(key in lanes and lanes[key][0] == op, "unpaired request")
                rows.append(Request(*key, op, int(a), int(b), int(c), *lanes.pop(key)[1]))
        elif line.startswith(summaries):
            name, *fields = line.split()
            if name.startswith("keys="):
                fields.insert(0, name)
                name = "plan"
            check(name not in stats, "duplicate client summary")
            stats[name] = {k: int(v) for k, v in (f.split("=") for f in fields)}
    check(not lanes and rows and len(stats) == len(summaries), "missing client records")
    plan = stats["plan"]
    check(plan.get("capacity", 0) == int(capacity), "unexpected capacity mode")
    rate, clients = plan["rate"], plan["clients"]
    limit = 262144 if grouped or capacity else 65536
    check(0 < clients <= 64 and 0 < rate and len(rows) == rate * plan["seconds"] <= limit,
          "incomplete schedule")
    totals = dict(after_get=0, after_set=0, blocked_ns=0, other_ns=0)
    for i, r in enumerate(rows):
        check((r.lane, r.seq) == (i % clients + 1, i // clients), "lane sequence")
        check(i * 10**9 // rate == r.scheduled <= r.sent <= r.finish, "client times")
        previous = rows[i - clients] if r.seq else None
        if previous:
            check(previous.finish <= r.sent, "overlapping client requests")
        if lanes is not None:
            check(0 < r.admitted <= r.issued <= r.ready <= r.output, "server times")
            check(not previous or previous.output <= r.admitted, "overlapping server requests")
            if capacity and r.op != "GET":
                check(bool(r.submitted) == (r.op == "SET"), "unexpected durable SET publication")
            if r.submitted:
                check(r.issued <= r.submitted <= r.data <= r.ready, "I/O times")
                if r.op == "SET":
                    check(r.data <= r.flush <= r.descriptor <= r.ready, "publication order")
                else:
                    check(not (r.flush or r.descriptor), "GET with publication")
            else:
                check(not (r.data or r.flush or r.descriptor), "unexpected I/O times")
        if r.op == "GET":
            occupied = max(0, previous.finish - r.scheduled) if previous else 0
            if occupied:
                totals["after_get" if previous.op == "GET" else "after_set"] += 1
            totals["blocked_ns"] += occupied
            totals["other_ns"] += r.sent - r.scheduled - occupied
    check(stats["DISPATCH"] == totals, "dispatch accounting")
    for op in ops:
        group = [r for r in rows if r.op == op]
        check(stats[op]["samples"] == len(group), "sample count")
        check(stats[op + "_SUM"] == dict(dispatch_ns=sum(r.sent - r.scheduled for r in group),
                                        rtt_ns=sum(r.finish - r.sent for r in group),
                                        elapsed_ns=sum(r.finish - r.scheduled for r in group)),
              "client accounting")
    deadline = plan["seconds"] * 10**9
    refused = [r for r in rows if r.op == "REFUSED"]
    errors = sum(r.finish <= deadline for r in refused)
    if capacity:
        check(stats["CAPACITY"] == dict(offered=len(rows), refused=len(refused),
                                         refused_in_window=errors), "refusal accounting")
    check(stats["LOAD"] == dict(completed=len(rows) - len(refused),
                                in_window=sum(r.finish <= deadline for r in rows) - errors,
                                drain_ns=max(0, max(r.finish for r in rows) - deadline)), "drain")
    return rows, stats


def summarize(rows, gaps, stats):
    # The first missed slot on each connection starts a run of dependent
    # delays. Walk back from the greatest occupied time to its first cause.
    stride = stats["plan"]["clients"]
    blocked = [(r.finish - rows[i + stride].scheduled, i) for i, r in enumerate(rows[:-stride])
               if r.finish > rows[i + stride].scheduled]
    peak, start = max(blocked, default=(0, None))
    while start is not None and start >= stride and rows[start - stride].finish > rows[start].scheduled:
        start -= stride
    gets = [r for r in rows if r.op == "GET"]
    late = [r for r in gets if r.finish - r.scheduled >= 250000]
    def first_for(op):
        return next((rows[i].breakdown() for _, i in blocked if rows[i].op == op), None)
    # Report paired thresholds rather than subtracting separate percentiles.
    return dict(plan=stats["plan"], load=stats["LOAD"], get=stats["GET"], set=stats["SET"],
                late_gets=len(late), dispatch_ge250=sum(r.sent - r.scheduled >= 250000 for r in late),
                server_ge250=sum(r.output - r.admitted >= 250000 for r in late),
                rtt_ge250=sum(r.finish - r.sent >= 250000 for r in late),
                blocked=len(blocked), max_block_ns=peak,
                first=rows[blocked[0][1]].breakdown() if blocked else None,
                first_set=first_for("SET"),
                onset=rows[start].breakdown() if start is not None else None,
                longest=max(rows, key=lambda r: r.finish - r.sent).breakdown(),
                gap_count=len(gaps), gap_max_ns=max((b - a for a, b in gaps), default=0))


INTERVALS = ("dispatch", "before", "server", "after")
CAUSES = INTERVALS + ("multiple", "combined")


def loopback_intervals(client, rows, onset=None):
    # Only for the local fixture, where the parent starts the server, proxy
    # and client in a single time namespace. Never infer a remote offset.
    origins = [line.split() for line in client.splitlines() if line.startswith("LOOPBACK_START ")]
    check(len(origins) == 1 and len(origins[0]) == 2, "missing or duplicate local clock origin")
    origin = int(origins[0][1])
    check(origin > 0, "invalid local clock origin")
    values = {key: [] for key in INTERVALS}
    counts = dict.fromkeys(CAUSES, 0)
    overlaps = 0
    first = None
    for r in rows:
        sent, finish = origin + r.sent, origin + r.finish
        check(sent <= r.admitted <= r.ready <= finish, "inconsistent loopback clocks")
        # The client may finish before the server thread returns from send.
        # Count only time inside the verified response and retain the overlap.
        boundary = min(r.output, finish)
        durations = (r.sent - r.scheduled, r.admitted - sent, boundary - r.admitted, finish - boundary)
        check(min(durations) >= 0 and sum(durations) == r.finish - r.scheduled, "interval accounting")
        if onset and (r.lane, r.seq) == (onset["lane"], onset["seq"]):
            first = dict(zip(INTERVALS, durations))
        if r.op != "GET":
            continue
        overlaps += r.output > finish
        over = []
        for key, duration in zip(INTERVALS, durations):
            values[key].append(duration)
            if duration >= 250000:
                over.append(key)
        if sum(durations) >= 250000:
            counts[over[0] if len(over) == 1 else "multiple" if over else "combined"] += 1
    n = len(values["dispatch"])
    check(n > 0, "missing GET intervals")
    return dict(counts=counts, overlaps=overlaps, onset_ns=first,
                sum_ns={k: sum(v) for k, v in values.items()},
                p99_ns={k: sorted(v)[(99 * n - 1) // 100] for k, v in values.items()})


def read_trial(path, *, loopback=False):
    client = (path / "client").read_text()
    rows, gaps, stats = parse(client, (path / "server").read_text())
    info = dict(line.split(":", 1) for line in (path / "info").read_text().splitlines() if ":" in line)
    joined = int(info.get("joined_sets", 0))
    groups = int(info.get("shared_commits", 0))
    bound = int(info.get("group_sets", 1))
    check(1 <= bound <= 8 and 0 <= groups <= joined <= groups * (bound - 1) and
          joined + groups <= stats["SET"]["samples"], "invalid shared commit counts")
    required = dict(reactor=1, async_writes=1, overlap_reads=1, read_depth=8, cache_mib=4,
                    checkpoints=0, reactor_queue_depth=0, rejected_commands=0, keys=4096,
                    async_commits=4096 + stats["SET"]["samples"] - joined)
    check(all(info.get(k) == str(v) for k, v in required.items()) and info["durability"] == "durable",
          "wrong server configuration or incomplete commits")
    check(all(r.submitted for r in rows if r.op == "SET"), "missing asynchronous mutation")
    summary = summarize(rows, gaps, stats)
    if loopback:
        summary["loopback"] = loopback_intervals(client, rows, summary["onset"])
    summary.update(async_gets=int(info["async_gets"]), queue_peak=int(info["reactor_queue_peak"]),
                   full=int(info["async_read_full"]))
    return summary


def report(trials):
    print("| Mix | Rate | Spin µs | GET P99 | P99.9 | SET P99 | Late GETs | Dispatch ≥250 | "
          "Server ≥250 | Blocked | Max gap | In window |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for t in trials:
        plan = t["plan"]
        dist = "hot" if "hot_keys" in plan else "uniform"
        metrics = [t["get"]["p99_ns"], t["get"]["p999_ns"], t["set"]["p99_ns"]]
        counts = [t[key] for key in ("late_gets", "dispatch_ge250", "server_ge250", "blocked")]
        gap = f"{t['gap_max_ns']/1000:,.1f}" if t["gap_count"] else "<250"
        fields = [dist, str(plan["rate"]), str(plan.get("spin_us", 60)),
                  *(f"{v/1000:,.1f}" for v in metrics), *(f"{v:,}" for v in counts), gap,
                  f"{t['load']['in_window']:,}"]
        print("| " + " | ".join(fields) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("trials", type=Path, nargs="+")
    cli.add_argument("--json", action="store_true", help="emit compact per-trial summaries")
    args = cli.parse_args()
    trials = [read_trial(p) for p in args.trials]
    if args.json:
        print(json.dumps(trials, indent=2))
    else:
        report(trials)
