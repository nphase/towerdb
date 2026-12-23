# SPDX-License-Identifier: BUSL-1.1
"""Partition time waiting on a storage owner by concurrent requests and maintenance."""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
from hashlib import sha256
from itertools import accumulate
import json
from pathlib import Path

from durable_report import check
from pcie_trace import REQUEST, observe
from request_delivery import verify_pair
from rotation_report import pairs

OLDER, LATER, BACKGROUND = 1, 2, 4
LABELS = ("uncovered", "earlier", "later", "both", "maintenance", "earlier_maintenance",
          "later_maintenance", "all")
COHORTS = ("GET", "SET", "millisecond", "five_ms", "peak")


class Intervals:
    """Sort by issue time. Concurrent IO can finish out of order."""
    def __init__(self, events):
        self.events = sorted(events)
        self.start = [r[0] for r in self.events]
        self.latest = list(accumulate((r[1] for r in self.events), max))

    def between(self, a, b):
        for i in range(bisect_right(self.latest, a), bisect_left(self.start, b)):
            row = self.events[i]
            if row[1] > a and row[0] < row[1]:
                yield row


def partition(a, b, requests, maintenance):
    """Half-open intervals. Charge every ns exactly once, including overlaps."""
    check(0 <= a <= b, "negative wait")
    result = Counter(samples=1, wait=b-a)
    if a == b:
        return result
    events = []
    for x,y,entry,op,_ in requests.between(a,b):
        mask = LATER if entry > a else OLDER
        if mask == LATER:
            result["gets" if op == 1 else "sets"] += 1
        events.extend(((max(a,x),mask),(min(b,y),-mask)))
    for x,y in maintenance.between(a,b):
        events.extend(((max(a,x),BACKGROUND),(min(b,y),-BACKGROUND)))
    last = a
    active = Counter()
    for stamp, change in sorted(events):
        result[LABELS[sum(k for k,v in active.items() if v)]] += stamp-last
        active[abs(change)] += 1 if change > 0 else -1
        last = stamp
    result["uncovered"] += b-last
    result["with_later"] = int(bool(result["gets"] or result["sets"]))
    return result


def analyze(folder, item, timing):
    verify_pair(item, timing)
    row = item["row"]
    path = folder/row["case"]
    raw = (path/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == timing["trace_sha256"], "different request recording")
    slices = []
    with (path/"observers.bin").open("rb") as f:
        check(sha256(f.read()).hexdigest() == item["observer_sha256"], "different owner recording")
        f.seek(0)
        observe(raw, f.fileno(), slices=slices, writes=[])
    groups = [[] for _ in range(4)]
    for r in REQUEST.iter_unpack(raw):
        # Forwarded requests reach the owner at dequeue. Local requests
        # start on the owner at admission. Ties do not count as later.
        groups[r[4]].append((r[6],r[11],r[16] or r[5],r[2],20*r[1]+r[0]))
    del raw
    slots = {r["slot"] for r in timing["peak"]["chain"]}
    totals = {k:Counter() for k in COHORTS}
    for group, events in zip(groups, slices, strict=True):
        requests = Intervals(group)
        background = Intervals((p[0],p[-1]) for _,p in events)
        for issued,_,entry,op,slot in group:
            gap = issued-entry
            if gap < 250000 and slot not in slots:
                continue
            result = partition(entry, issued, requests, background)
            if slot in slots:
                totals["peak"].update(result)
            if gap >= 250000:
                totals["GET" if op == 1 else "SET"].update(result)
            if gap >= 1000000:
                totals["millisecond"].update(result)
            if gap >= 5000000:
                totals["five_ms"].update(result)
    summary = dict(case=row["case"], trace_sha256=timing["trace_sha256"],
                   observer_sha256=item["observer_sha256"], groups=totals)
    verify(summary, item, timing)
    return summary


def verify(summary, item, timing):
    verify_pair(item, timing)
    groups = summary["groups"]
    check(summary["case"] == item["row"]["case"] and summary["trace_sha256"] == timing["trace_sha256"]
          and summary["observer_sha256"] == item["observer_sha256"] and set(groups) == set(COHORTS),
          "wrong overlap recording")
    for key, r in groups.items():
        check(set(r) <= {*LABELS,"samples","wait","gets","sets","with_later"} and
              all(type(x) is int and x >= 0 for x in r.values()) and
              sum(r.get(k,0) for k in LABELS) == r.get("wait",0) and
              r.get("with_later",0) <= min(r.get("samples",0),r.get("gets",0)+r.get("sets",0)) and
              bool(r.get("with_later")) == any(r.get(k) for k in ("later","both","later_maintenance","all")),
              "unbalanced queue activity")
        if key != "peak":
            limit = {"millisecond":1000000, "five_ms":5000000}.get(key,250000)
            check(r.get("wait",0) >= limit*r.get("samples",0), "short wait")
    chain = timing["peak"]["chain"]
    check(groups["peak"]["samples"] == len(chain) and
          groups["peak"]["wait"] == sum(link["server_ns"]["queue"] for link in chain),
          "different peak chain")
    for metric in ("samples","wait","with_later",*LABELS):
        check(groups["five_ms"].get(metric,0) <= groups["millisecond"].get(metric,0)
              <= sum(groups[op].get(metric,0) for op in ("GET","SET")), "wrong subset")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("server", type=Path)
    cli.add_argument("schedule", type=Path)
    cli.add_argument("delivery", type=Path)
    args = cli.parse_args()
    trials = list(map(json.loads, args.schedule.read_text().splitlines()))
    pairs(trials, cache=True)
    timings = map(json.loads, args.delivery.read_text().splitlines())
    for item, timing in zip((t for t in trials if "trace" in t), timings, strict=True):
        print(json.dumps(analyze(args.server, item, timing), sort_keys=True), flush=True)
