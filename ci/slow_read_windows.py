# SPDX-License-Identifier: BUSL-1.1
"""Match >=5 ms read commands to possible issuers and to waiting requests on the same owner."""
import argparse
from bisect import bisect_left, bisect_right
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
from owner_watch import BUDGET, LIMIT, NS, read_timing, snapshot
from pcie_queue import charge, read, union
from pcie_trace import REQUEST
from queue_exposure import schedule


class Windows:
    def __init__(self, commands):
        self.ops = sorted(commands)
        self.starts = [r[0] for r in self.ops]
        self.matches = [set() for _ in commands]
        self.union = union((a, b) for a, b, _ in self.ops)
        self.ends = [b for _, b in self.union]
        self.wait = {"GET": [0], "SET": [0]}

    def candidate(self, kind, a, b, submit=None):
        # For GET, the recorded submission is AFTER reader->submit.
        # Probes and maintenance can only bracket the whole transfer.
        for i in range(bisect_left(self.starts, a), bisect_right(self.starts, b if submit is None else submit)):
            _, end, _ = self.ops[i]
            if end <= b and (submit is None or end >= submit):
                self.matches[i].add(kind)

    def account(self, op, a, b):
        if a != b:
            charge(self.wait[op], self.union, self.ends, a, b)

    def summary(self):
        check(all(self.matches), "unattributed read")
        return dict(commands=[[end-start, gap, "".join(sorted(match))]
                              for (start, end, gap), match in zip(self.ops, self.matches, strict=True)],
                    GET=self.wait["GET"][0], SET=self.wait["SET"][0])


def collect(folder, item):
    t = item["trace"]
    raw = (folder/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == t["trace_sha256"], "different request recording")
    start = min(x[5] for x in REQUEST.iter_unpack(raw))
    duration = max(x[12] for x in REQUEST.iter_unpack(raw))-start
    slices = []
    with (folder/"observers.bin").open("rb") as f:
        check(sha256(f.read()).hexdigest() == item["observer_sha256"], "different owner recording")
        records = snapshot(f.fileno(), 4, start, duration, timing=True, slices=slices)
        storage = read_timing(f.fileno(), 4, start, duration, records)
    check(storage == t["storage"]["owners"], "read counters changed")
    windows = []
    first = -start % NS
    stop = first + t["storage"]["seconds"]*NS
    for record, jobs in zip(records, slices, strict=True):
        w = Windows([(start+a, start+b, gap) for op, a, b, _, _, gap in record["io"]
                     if op == "R" and first <= b < stop])
        for kind, points in jobs:
            w.candidate("C" if kind == "C" else "E", points[0], points[1])
        windows.append(w)
    for x in REQUEST.iter_unpack(raw):
        w = windows[x[4]]
        w.account("GET" if x[2] == 1 else "SET", x[16] or x[5], x[6])
        if x[2] == 1 and x[7]:
            w.candidate("G", x[6], x[8], x[7])
        elif x[2] == 2:
            if x[13]:
                w.candidate("P", x[13], x[14])
            # A grouped follower can verify its key synchronously while
            # the leader is staging. The trace has no per-read group ID.
            w.candidate("S", x[14] or x[6], x[7])
    result = dict(case=t["case"], trace_sha256=t["trace_sha256"],
                  observer_sha256=item["observer_sha256"], owners=[w.summary() for w in windows])
    verify(item, result)
    return result


def verify(item, result):
    t = item["trace"]
    check(result["case"] == t["case"] and result["trace_sha256"] == t["trace_sha256"] and
          result["observer_sha256"] == item["observer_sha256"] and len(result["owners"]) == 4,
          "different read recording")
    for owner, bins in zip(result["owners"], t["storage"]["owners"], strict=True):
        check(len(owner["commands"]) == sum(row[3] for row in bins) and
              sum(gap >= BUDGET for _, gap, _ in owner["commands"]) <= sum(row[2] for row in bins),
              "wrong read count")
        for length, gap, mask in owner["commands"]:
            check(type(length) is int and type(gap) is int and length >= LIMIT and
                  0 < gap <= length and mask and set(mask) <= set("CEGPS") and
                  mask == "".join(sorted(set(mask))), "invalid read window")
    for op in ("GET", "SET"):
        check(all(type(w[op]) is int and w[op] >= 0 and (w["commands"] or w[op] == 0)
                  for w in result["owners"]) and
              sum(w[op] for w in result["owners"]) <= item["queue"][op]["queue"], "excess wait")


def report(items, results):
    trials = schedule(items)
    check(len(trials) == len(results), "missing slow commands")
    print("| Run | ≥5 ms reads | GET only | Probe only | SET staging only | Cleaner only | Expiry only | Multiple | "
          "Max poll gap µs | Owner wait during slow reads s | All owner wait s |")
    print("|"+"---:|"*11)
    for (i, item), result in zip(trials, results, strict=True):
        verify(item, result)
        events = [x for owner in result["owners"] for x in owner["commands"]]
        labels = [e[2] for e in events]
        counts = [labels.count(k) for k in "GPSCE"]
        gap = max((x[1] for x in events), default=0)
        waiting = sum(w["GET"]+w["SET"] for w in result["owners"])
        total = sum(item["queue"][op]["queue"] for op in ("GET", "SET"))
        print(f"| {i} | {len(events)} | " + " | ".join(map(str, counts)) +
              f" | {len(events)-sum(counts)} | {gap/1000:.1f} | {waiting/1e9:.3f} | {total/1e9:.3f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recordings", type=Path)
    mode.add_argument("--windows", type=Path)
    args = cli.parse_args()
    items = read(args.results)
    if args.recordings:
        for _, item in schedule(items):
            trial = collect(args.recordings/item["row"]["case"], item)
            print(json.dumps(trial, separators=(",", ":")), flush=True)
    else:
        report(items, read(args.windows))
