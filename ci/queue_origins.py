# SPDX-License-Identifier: BUSL-1.1
"""Match connection queues to their first exchange, independently of server wall clocks."""
import argparse
from array import array
from collections import Counter
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import subprocess
import tempfile

from dispatch_report import TARGET, percentile
from durable_report import check
from exchange_bounds import recordings
from pcie_trace import REQUEST, durations
from queue_writes import KINDS, callbacks, overlap
from slow_chain import PERIOD

COUNTS = "gets sets refused blocked wait set_wait replay_wait late replay_late solo_late".split()
CLASSES = ("dispatch", "outside", "queue", "descriptor", "data", "probe", "mixed")


def check_peak(peak, clients, lane, second):
    length, remaining, first, largest, read = peak
    for slot, op, due, ready, sent, finish in (first, largest, read):
        check(op in ("G", "S", "R") and 0 <= due <= ready <= sent <= finish and slot >= 0
              and (clients != 20 or slot % clients == lane), "invalid event")
    check(first[2] == first[3] and first[0] <= largest[0] < read[0] and read[1] == "G"
          and 0 <= remaining <= read[3]-read[2] and read[3] > read[2]
          and read[2]//10**9 == second-1 and first[5] <= largest[5] <= read[3]
          and first[5]-first[3] <= largest[5]-largest[3] and length > 0
          and (clients != 20 or length*clients == read[0]-first[0]), "invalid blocked read")


def inspect(path, windows, clients=20):
    """Check all lanes against the normal client output, including split streams."""
    totals = Counter()
    longest = []
    with path.open() as f:
        for i, window in enumerate(windows, 1):
            sums = Counter()
            for lane in range(clients):
                row = json.loads(next(f, "null"))
                check(row and row.pop("second") == i and row.pop("lane") == lane, "lane order")
                peak = row.pop("peak")
                check(set(row) == set(COUNTS) and all(type(x) is int and x >= 0 for x in row.values())
                      and row["solo_late"] <= row["replay_late"] <= row["late"] <= row["gets"]
                      and row["blocked"] <= row["gets"] and row["late"]-row["solo_late"] <= row["blocked"]
                      and max(row["replay_wait"], row["set_wait"]) <= row["wait"]
                      and bool(peak) == bool(row["blocked"]) == bool(row["wait"]), "queue counts")
                if peak:
                    check_peak(peak, clients, lane, i)
                    wait = peak[4][3]-peak[4][2]
                    check(wait <= row["wait"] <= row["blocked"]*wait, "inconsistent peak")
                    if not longest or wait > longest[4][3]-longest[4][2]:
                        longest = peak
                sums.update(row)
            check(i == window["second"] and sums["wait"] == window["blocked_ns"]
                  and all(sums[k] == window[k] for k in ("gets", "sets", "refused", "late")),
                  "different measured window")
            totals.update(sums)
        final = json.loads(next(f, "null"))
        check(final and not f.read() and final["seconds"] == len(windows) and final["lanes"] == clients
              and final["gets"] == totals["gets"]
              and 0 <= final["solo_p99_ns"] <= final["replay_p99_ns"] <= final["p99_ns"],
              "missing or inconsistent queue summary")
    return dict(**totals, peak=longest, **{k: final[k] for k in ("p99_ns", "replay_p99_ns", "solo_p99_ns")})


def inspect_client(path, data, clients):
    # The control connection still carries only the original report.
    windows, gets = [], []
    for line in BytesIO(data):
        if line.startswith((b"WINDOW ", b"GET ")):
            values = dict(x.split("=") for x in line.decode().split()[1:])
            (windows if line.startswith(b"WINDOW ") else gets).append(
                {k: int(v) for k, v in values.items()})
    check(windows and len(gets) == 1, "incomplete client report")
    q = inspect(path, windows, clients)
    check(q["p99_ns"] == gets[0]["p99_ns"] and q["gets"] == gets[0]["samples"],
          "client p99 or count mismatch")
    return q


def classify(due, sent, finish, record):
    # Only for a queue's first exchange. Compare intervals measured on
    # their own clocks. Require a strict majority at a 5% rate allowance.
    elapsed = finish-due
    spans = durations(record)
    if 2*(sent-due) > elapsed:
        return "dispatch"
    if 2*(100*(finish-sent)-105*sum(spans)) > 100*elapsed:
        return "outside"
    for stage, name in ((2, "queue"), (7, "descriptor"), (5, "data"), (4, "probe")):
        if 2*95*spans[stage] > 100*elapsed:
            return name
    return "mixed"


def paired(folder, item, summary):
    trace = item["trace"]
    raw = (folder/"requests.bin").read_bytes()
    client = (folder/"client").read_bytes()
    check(sha256(raw).hexdigest() == trace["trace_sha256"] and
          sha256(client).hexdigest() == trace["client_sha256"], "wrong raw recording")
    count = 960000
    first, last = 1 << 64, 0
    groups = [set() for _ in range(4)]
    offsets = array("i", [-1])*count
    for i, r in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*r[1]+r[0]-1
        check(slot < count and 1 <= r[0] <= 20 and offsets[slot] < 0, "server order")
        offsets[slot] = i*REQUEST.size
        first, last = min(first, r[5]), max(last, r[12])
        if r[2] == 2:
            groups[r[4]].add(r[9:12])
    commands = callbacks(folder, item, first, last, groups) if "commands" in item else None
    cover = dict.fromkeys((*KINDS, "combined", "other", "tight"), 0) if commands else None

    # Independent replay. Removing the first exchange can save only
    # the smallest observed backlog since that exchange, including now.
    finish, head, saving = [0]*20, [None]*20, [0]*20
    weights = dict.fromkeys(CLASSES, 0)
    totals = Counter()
    replay, solo = [], []
    lines = (r.split() for r in client.splitlines() if r.startswith(b"CLIENT "))
    for s, parts in zip(range(count), lines, strict=True):
        _, lane, seq, kind, due, sent, end = parts
        k = s%20
        due, sent, end = int(due), int(sent), int(end)
        write = (k+s//20) % 20 in (0, 7, 14)
        check((int(lane), int(seq), kind, due) == (k+1, s//20, b"SET" if write else b"GET", s*PERIOD)
              and max(due, finish[k]) <= sent < end and offsets[s] >= 0, "client order")
        wait = max(0, finish[k]-due)
        if wait:
            saving[k] = min(saving[k], wait)
            if not write:
                start, tx, rx, was_write = head[k]
                record = REQUEST.unpack_from(raw, offsets[start])
                check(record[2] == 1+was_write, "different head")
                weights[classify(start*PERIOD, tx, rx, record)] += wait
                if commands:
                    label, tight = overlap(record, commands[record[4]], rx-start*PERIOD)
                    cover[label] += wait
                    if tight:
                        cover["tight"] += wait
                totals["set_wait"] += wait if was_write else 0
                totals["blocked"] += 1
                totals["replay_wait"] += wait-saving[k]
        else:
            head[k] = (s, sent, end, write)
            saving[k] = end-due
        if not write:
            replay.append(end-due-(saving[k] if wait else 0))
            solo.append(end-due-wait)
        finish[k] = end

    for name, latencies in (("replay", replay), ("solo", solo)):
        totals[name+"_late"] = sum(x >= TARGET for x in latencies)
        totals[name+"_p99_ns"] = percentile(sorted(latencies), 9900)
    check(all(totals[k] == summary[k] for k in
              ("set_wait", "blocked", "replay_wait", "replay_late", "solo_late",
               "replay_p99_ns", "solo_p99_ns")), "replay disagrees with raw times")
    return weights, cover


def verify(result, item):
    row, trace = item["row"], item["trace"]
    check(result["case"] == row["case"] and result["client"] == trace["client_sha256"]
          and result["server"] == trace["trace_sha256"], "different trace")
    check(all(type(result[k]) is int and result[k] >= 0 for k in COUNTS)
          and result["blocked"] == row["DISPATCH"]["after_set"] + row["DISPATCH"]["after_get"]
          and result["wait"] == row["DISPATCH"]["blocked_ns"]
          and result["late"] == sum(w["late"] for w in row["windows"])
          and (result["gets"], result["sets"], result["refused"]) == (816000, 144000, 0)
          and 0 <= result["solo_p99_ns"] <= result["replay_p99_ns"]
          <= result["p99_ns"] == row["GET"]["p99_ns"]
          and result["solo_late"] <= result["replay_late"] <= result["late"]
          and result["late"]-result["solo_late"] <= result["blocked"]
          and max(result["set_wait"], result["replay_wait"]) <= result["wait"], "queue totals")
    weights = result["weights"]
    check(set(weights) == set(CLASSES) and all(type(x) is int and x >= 0 for x in weights.values())
          and sum(weights.values()) == result["wait"], "unbalanced waiting")
    writes = result["writes"]
    if "commands" in item:
        check(set(writes) == {*KINDS, "combined", "other", "tight"} and
              all(type(x) is int and x >= 0 for x in writes.values()) and
              sum(writes.values())-writes["tight"] == result["wait"] and
              writes["tight"]+writes["other"] <= result["wait"] and writes["own"] <= result["set_wait"],
              "descriptor overlap totals")
    else:
        check(writes is None, "unexpected callback data")
    peak = result["peak"]
    check_peak(peak, 20, peak[4][0]%20, peak[4][2]//10**9+1)
    for slot, op, due, ready, sent, end in peak[2:]:
        write = (slot%20+slot//20) % 20 in (0, 7, 14)
        check(slot < 960000 and due == slot*PERIOD and op == ("S" if write else "G")
              and end-due <= row["SET" if write else "GET"]["max_ns"], "wrong peak schedule")


def collect(binary, folder, item):
    with tempfile.TemporaryDirectory() as d:
        path = Path(d)/"origins"
        with (folder/"client").open("rb") as f:
            subprocess.run([binary, "16000", "60", path], stdin=f, check=True)
        result = inspect(path, item["row"]["windows"])
    weights, writes = paired(folder, item, result)
    result.update(case=item["row"]["case"], client=item["trace"]["client_sha256"],
                  server=item["trace"]["trace_sha256"], weights=weights, writes=writes)
    verify(result, item)
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, help="directory with numbered raw recording directories")
    source.add_argument("--results", type=Path)
    cli.add_argument("--binary", type=Path, default=Path("build/queue_replay"))
    args = cli.parse_args()
    if args.collect:
        for i, item in enumerate(recordings(), 1):
            print(json.dumps(collect(args.binary, args.collect/str(i), item), separators=(",", ":")), flush=True)
    else:
        results = map(json.loads, args.results.read_text().splitlines())
        for i, (row, item) in enumerate(zip(results, recordings(), strict=True), 1):
            verify(row, item)
            print(i, *(row[k] for k in ("wait", "set_wait", "replay_wait", "late", "replay_late",
                                        "solo_late", "p99_ns", "replay_p99_ns", "solo_p99_ns")),
                  *(row["weights"][k] for k in CLASSES), row["writes"])
