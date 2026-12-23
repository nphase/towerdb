# SPDX-License-Identifier: BUSL-1.1
"""Measure possible overlap in historical GET queues and check the real policy comparison."""
import argparse
from collections import Counter, namedtuple
import json
from pathlib import Path

from durable_report import check
import live_pair
from live_schedule import Versions
from cycle_ledger import expires
from reactor_group import key_hash
from reclaim_reads_report import compare, PROBE_ORDERS
from stream_check import verify

Entry = namedtuple("Entry", "arrival issued op key timed begin done")


def pending_reads(entries, leader, start, stop, depth):
    """Hold the observed queue fixed. Assume all spare read credits are available."""
    buckets = {key_hash(e.key) % 4096 for e in entries if e.op == 2}
    available = depth-1
    blocked = None
    extra = Counter()
    for i, e in enumerate(entries):
        if not available or e.timed or (blocked is not None and i-blocked > 15):
            break
        if e.op == 2 or e.key == leader:
            if blocked is None:
                blocked = i
            continue
        if blocked is not None and key_hash(e.key) % 4096 in buckets:
            continue
        name = "scan" if blocked is not None else "front"
        extra[name] += 1
        extra[name+"_ns"] += min(e.issued, stop)-start
        available -= 1
    return extra


def window(entries, first, last, depth):
    entries.sort()
    probes = sorted((e.begin, e.done, e.key) for e in entries if e.begin and first <= e.begin < last)
    pending = []
    pos = 0
    totals = Counter(probes=len(probes))
    for start, stop, leader in probes:
        while pos < len(entries) and entries[pos].arrival <= start:
            if entries[pos].issued > start:
                pending.append(entries[pos])
            pos += 1
        pending = [e for e in pending if e.issued > start]
        check(len(pending) < 20, "more waiters than other sockets")
        for e in pending:
            if e.op == 1:
                totals["waiting"] += 1
                totals["overlap_ns"] += min(e.issued, stop)-start
        totals.update(pending_reads(pending, leader, start, stop, depth))
    check(totals["front"] + totals["scan"] <= totals["waiting"]
          and totals["front_ns"] + totals["scan_ns"] <= totals["overlap_ns"], "excess probe overlap")
    return totals


def replay(folder):
    stream = verify(folder/"stream.txt")
    plan = stream["live"]
    schedule = Versions(plan["count"], plan["commands"])
    begin = (stream["seconds"]-plan["read_seconds"])//2 * plan["rate"]
    end = begin + plan["read_seconds"]*plan["rate"]
    owners = [[] for _ in range(4)]
    first = [None]*20
    last = [None]*20

    def observe(r, s, parts):
        key = live_pair.key_for(r.slot, schedule, plan, begin, end)
        mixed = r.slot if r.slot < end else r.slot-(end-begin)
        timed = s.op == 2 and expires(mixed+1)
        owners[s.owner].append(Entry(s.dequeued or s.admitted, s.issued, s.op, key, timed, s.probe_start, s.probe_end))
        lane = s.lane-1
        if first[lane] is None:
            first[lane] = s.admitted
        last[lane] = s.sent

    pair = live_pair.inspect(folder, stream, observe)
    check(json.loads((folder/"verified.json").read_text())["paired"] == pair, "changed capture")
    # Eliminate both boundaries, where an uncaptured command could
    # occupy another lane. All these fixtures used read depth eight.
    start, stop = max(first), min(last)
    check(start < stop, "no complete interval for all lanes")
    total = Counter()
    for owner in owners:
        total.update(window(owner, start, stop, 8))
    return total


def opportunities(base):
    lines = ["| Original capture | Probes | Waiting GETs | Front | Behind | All overlap ms | Front ms | Behind ms |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for name in ("live-pair", "live-pair-loopback", "live-pair-target"):
        for trial in ("1-G", "2-F"):
            c = replay(base/name/trial)
            lines.append(f'| {name}/{trial} | {c["probes"]:,} | {c["waiting"]:,} | {c["front"]:,} | '
                         f'{c["scan"]:,} | {c["overlap_ns"]/1e6:.3f} | {c["front_ns"]/1e6:.3f} | {c["scan_ns"]/1e6:.3f} |')
    return lines


def measured(folder, order):
    check(order in PROBE_ORDERS, "need matched probe policies")
    trials = compare(folder, order, settled=True)
    lines = ["| Trial | Probes | Front | Inspected | Behind | Submitted | Late GETs | Missed seconds | GET p99 ms | SET p99 ms |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for t in trials:
        c = t["probe"]
        lines.append(f'| {t["trial"]} | {c["probes"]:,} | {c["front"]:,} | {c["checks"]:,} | '
                     f'{c["scanned"]:,} | {c["submitted"]:,} | {t["late"]:,} | {t["missed"]} | '
                     f'{t["p99_ms"]:.3f} | {t["set_p99_ms"]:.3f} |')
    return lines


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", nargs="?", choices=PROBE_ORDERS)
    args = cli.parse_args()
    print("\n".join(measured(args.folder, args.order) if args.order else opportunities(args.folder)))
