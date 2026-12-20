# SPDX-License-Identifier: BUSL-1.1
"""Separate SET waiting, SET publication and GET waiting on recorded virtual SSDs."""
import argparse
import json
from hashlib import sha256
from pathlib import Path

from blocked_queue import clipped
from cycle_report import wire_order
from durable_report import check
from lane_replay import METRICS, replay, verify_metrics
from pcie_queue import uncovered, union
from pcie_trace import REQUEST, observe
from read_path_budget import DIRECTORY

SUITES = {"maintenance": "gce-pcie-maintenance", "commands": "gce-pcie-commands",
          "rotation": "gce-rotation", "cache": "gce-cache"}
WRITE_ONLY = ("half_set_queue", "set_queue", "set_publication", "set_both")
PARTS = ("foreground", "cleaning", "expiry")
BASE = ("observed", *WRITE_ONLY, "get_queue", "no_queue")
CASES = BASE + PARTS


def recordings(suite):
    rows = list(map(json.loads, (DIRECTORY/(SUITES[suite]+".jsonl")).read_text().splitlines()))
    check([r["row"]["case"] for r in rows] == wire_order("pcie-"+suite), "wrong input schedule")
    return [r for r in rows if "trace" in r]


def discounts(request, cost, spans):
    # Queue ends at issue. Publication starts at submission, after
    # prepare and any overwrite probe, and ends at reply readiness.
    check(request[2] in (1, 2) and len(spans) == 13 and min(spans) >= 0 and sum(spans) <= cost,
          "invalid server timing")
    write = request[2] == 2
    waiting = spans[2]
    queue = waiting if write else 0
    publication = sum(spans[5:9]) if write else 0
    check(0 <= waiting and 0 <= publication and waiting+publication <= cost,
          "owner stages outside the round trip")
    return (0, queue//2, queue, publication, queue+publication, waiting-queue, waiting)


class Overlap:
    """Subtract disjoint parts of the SET wait using only the owner's clock."""
    def __init__(self, path, item):
        raw = (path/"requests.bin").read_bytes()
        check(sha256(raw).hexdigest() == item["trace"]["trace_sha256"], "wrong request recording")
        slices = []
        with (path/"observers.bin").open("rb") as f:
            check(sha256(f.read()).hexdigest() == item["observer_sha256"], "wrong observer recording")
            f.seek(0)
            observe(raw, f.fileno(), slices=slices)
        active = [[] for _ in range(4)]
        for x in REQUEST.iter_unpack(raw):
            active[x[4]].append((x[6], x[11]))
        self.index = []
        for requests, events in zip(active, slices, strict=True):
            merged = union(requests)
            other = uncovered(events, merged)
            self.index.append((merged, [b for _, b in merged], other, [b for _, b, _ in other]))
        self.active, self.stages = 0, [0]*8

    def savings(self, x, cost, spans):
        base = discounts(x, cost, spans)
        if x[2] == 1:
            return base + (0, 0, 0)
        start, stop = x[16] or x[5], x[6]
        active, ends, maintenance, stops = self.index[x[4]]
        foreground = sum(b-a for a, b, _ in clipped(active, ends, start, stop))
        parts = [0, 0]
        for a, b, (stage,) in clipped(maintenance, stops, start, stop):
            parts[stage//4] += b-a
            self.stages[stage] += b-a
        self.active += foreground
        check(foreground + sum(parts) <= spans[2], "double-counted owner wait")
        return base + (foreground, *parts)


def verify(result, item):
    verify_metrics(result, item, CASES, (*WRITE_ONLY, *PARTS))
    expected = item["queue"]["SET"]
    check(result["observer_sha256"] == item["observer_sha256"] and result["active"] == expected["active"]
          and result["maintenance"] == expected["maintenance"], "mismatched owner intervals")
    tests = result["scenarios"]
    for part in PARTS:
        check(all(tests[part][k] >= tests["set_queue"][k] for k in METRICS), "part exceeds whole queue")
    for chain in (("observed", "half_set_queue", "set_queue", "set_both"),
                  ("observed", "set_publication", "set_both"),
                  ("set_queue", "no_queue"), ("observed", "get_queue", "no_queue")):
        for before, after in zip(chain, chain[1:]):
            check(all(tests[before][k] >= tests[after][k] for k in METRICS), "nonmonotone stage replay")
    # Removing a SET wait can change subsequent backlog but cannot
    # change any GET's own time remaining after earlier replies.
    def service(name):
        return tests[name]["elapsed_ns"]-tests[name]["blocked_ns"]
    check(service("get_queue") == service("no_queue"), "GET service changed between queue replays")


def load(path):
    results = list(map(json.loads, path.read_text().splitlines()))
    cases = [item for suite in SUITES for item in recordings(suite)]
    check(len(cases) == len(results) == 14, "missing SSD recordings")
    known = {}
    for suite in ("commands", "rotation", "cache"):
        for line in (DIRECTORY/f"gce-{suite}-lanes.jsonl").read_text().splitlines():
            earlier = json.loads(line)
            known[earlier["case"]] = earlier["scenarios"]
    check(len(known) == 10 and set(known) == {item["row"]["case"] for item in cases[4:]},
          "missing previous queue replay")
    for result, item in zip(results, cases, strict=True):
        verify(result, item)
        earlier = known.get(result["case"])
        if earlier is not None:
            check(all(result["scenarios"][k] == earlier[k] for k in ("observed", "no_queue")),
                  "previous replay differs")
    return results


def table(results):
    yield "| Remote minute | Measured | Half SET queue | No SET queue | No SET publication | Neither SET stage | No GET queue | Neither queue |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in results:
        label = r["case"].split("-")[1].removeprefix("nativeinline").removesuffix("trace")
        values = [r["scenarios"][s]["p99_ns"]/1000 for s in BASE]
        yield f"| {label} {r['case'][-1]} | " + " | ".join(f"{n:,.1f}" for n in values) + " |"
    yield ""
    yield "| Remote minute | Measured | No foreground overlap | No cleaning overlap | No expiry overlap | No SET queue |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: |"
    for r in results:
        label = r["case"].split("-")[1].removeprefix("nativeinline").removesuffix("trace")
        values = [r["scenarios"][s]["p99_ns"]/1000 for s in ("observed", *PARTS, "set_queue")]
        yield f"| {label} {r['case'][-1]} | " + " | ".join(f"{n:,.1f}" for n in values) + " |"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", choices=SUITES)
    source.add_argument("--results", type=Path)
    cli.add_argument("--raw", type=Path)
    args = cli.parse_args()
    if args.collect:
        check(args.raw is not None, "supply the raw capture directory for this suite")
        for item in recordings(args.collect):
            overlap = Overlap(args.raw/item["row"]["case"], item)
            result = replay(args.raw, item, CASES, overlap.savings)
            result.update(observer_sha256=item["observer_sha256"], active=overlap.active,
                          maintenance=overlap.stages)
            del overlap
            verify(result, item)
            print(json.dumps(result, sort_keys=True, separators=(",", ":")), flush=True)
    else:
        print("\n".join(table(load(args.results))))
