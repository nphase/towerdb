# SPDX-License-Identifier: BUSL-1.1
"""Replay the queues leading to late GETs without aligning two hosts' clocks."""
import argparse
from bisect import bisect_right
from copy import deepcopy
import heapq
import json
from pathlib import Path

from capture_paths import SSD_FLOOR
from durable_report import check
from live_capture import NS
import live_pair
from read_interval_report import compare
from stream_check import TARGET_NS, verify


def active_writes(intervals, begin, end):
    slots = []
    cursor = begin
    duration = 0
    for a, b, slot in sorted(intervals):
        left, right = max(begin, a), min(end, b)
        if left < right:
            slots.append(slot)
            duration += max(0, right-max(cursor, left))
            cursor = max(cursor, right)
    check(0 <= duration <= end-begin, "unbalanced active SET intervals")
    return slots, duration


class Paths:
    def __init__(self, rate):
        self.rate = rate
        self.lanes = [None] * 20
        self.peak = None
        self.reads = [[] for _ in range(20)]
        self.poller = None
        self.writes = [[] for _ in range(4)]
        self.heads = set()
        self.counts = {threshold: dict.fromkeys(("late", "wait", "own", "server", "data", "set_head",
                                                 "get_head", "clipped"), 0)
                       for threshold in (TARGET_NS, SSD_FLOOR)}

    def observe(self, r, s, parts):
        lane = r.slot % 20
        due = r.slot * NS // self.rate
        ready = max(due, r.previous)
        wait = ready - due
        dispatch, rtt = r.sent - ready, r.finish - r.sent
        path = self.lanes[lane]
        if path:
            check(path["finish"] == r.previous and path["last"] + 20 == r.slot, "missing lane predecessor")
        if not path or not wait:
            path = self.lanes[lane] = dict(first=r.slot, due=due, carry=wait, commands=0, sets=0,
                                          head="clipped" if wait else ("get_head" if r.get else "set_head"),
                                          dispatch=0, rtt=0, server=0, data=0, largest=None)
        server = s.sent - s.admitted
        path.update(last=r.slot, finish=r.finish, elapsed=r.finish-due, span=due-path["due"])
        path["commands"] += 1
        path["sets"] += 1 - r.get
        path["dispatch"] += dispatch
        path["rtt"] += rtt
        path["server"] += server
        path["data"] += parts["data"]
        if not path["largest"] or server > path["largest"]["ns"]:
            path["largest"] = dict(slot=r.slot, op="GET" if r.get else "SET", owner=s.owner,
                                   ns=server, stages=parts, queue_start=s.dequeued or s.admitted)
        check(path["carry"] + path["dispatch"] + path["rtt"] - path["span"] == path["elapsed"],
              "unbalanced client queue")
        if not r.get:
            self.writes[s.owner].append((s.issued, s.ready, r.slot))
            return
        if path["elapsed"] >= SSD_FLOOR:
            self.heads.add(path["first"])
        self.reads[lane].append((s.submitted, s.data, r.slot, s.owner, path["first"], path["elapsed"]))
        if not self.peak or path["elapsed"] > self.peak["elapsed"]:
            self.peak = deepcopy(path)
        for threshold, totals in self.counts.items():
            if r.finish - due < threshold:
                continue
            totals["late"] += 1
            totals["wait"] += wait >= threshold
            totals["own"] += r.finish-ready >= threshold
            totals["server"] += server >= threshold
            totals["data"] += parts["data"] >= threshold
            totals[path["head"]] += 1

    def target(self, origin, trace):
        # CLOCK_MONOTONIC is shared by the target and server processes.
        # Each gap's CPU sample brackets the entire gap. Charge all of
        # that upper bound even if this read overlaps just part of it.
        gaps = [(a+origin, b+origin, cpu) for a, b, cpu in trace["gaps"]]
        ends = [g[1] for g in gaps]
        def coverage(begin, end):
            at = bisect_right(ends, begin)
            total = off = longest = 0
            while at < len(gaps) and gaps[at][0] < end:
                a, b, cpu = gaps[at]
                overlap = min(b, end) - max(a, begin)
                total += overlap
                longest = max(overlap, longest)
                off += max(0, overlap-cpu)
                at += 1
            check(0 <= off <= total <= end-begin, "target gap accounting")
            return dict(gaps=total, longest=longest, inactive=off)

        slow = covered = inactive = 0
        peak = None
        for lane in self.reads:
            for begin, end, slot, owner, _, elapsed in lane:
                if end-begin < TARGET_NS:
                    continue
                slow += 1
                measurement = coverage(begin, end)
                covered += measurement["gaps"] >= TARGET_NS
                inactive += measurement["inactive"] >= TARGET_NS
                if not peak or end-begin > peak["data"]:
                    peak = dict(slot=slot, owner=owner, data=end-begin, elapsed=elapsed, **measurement)
        common = self.simultaneous()
        if common:
            common.update(coverage(common["begin"], common["begin"]+common["ns"]))
        # The largest server interval on the path to the peak scheduled
        # GET may be a predecessor. Check concurrent SET service without
        # adding the same publication twice for members of one group.
        queue = None
        if self.peak:
            request = self.peak["largest"]
            begin = request["queue_start"]
            length = request["stages"]["queue"]
            end = begin + length
            intervals = self.writes[request["owner"]]
            slots, occupied = active_writes(intervals, begin, end)
            queue = dict(slot=request["slot"], op=request["op"], owner=request["owner"],
                         ns=length, sets=slots, active=occupied, **coverage(begin, end))
        self.poller = dict(slow=slow, covered=covered, inactive=inactive, peak=peak, common=common, queue=queue)

    def simultaneous(self):
        """Find the longest common submit-to-callback interval on all 20 sockets."""
        # Each lane has at most one outstanding command. At each new
        # submission the most recent interval on every other lane is
        # the only candidate. Ignore GETs that didn't touch storage.
        streams = [filter(lambda row: row[0] < row[1], lane) for lane in self.reads]
        active = [None]*20
        duration = 0
        for row in heapq.merge(*streams):
            active[row[2] % 20] = row
            if None in active:
                continue
            end = min(x[1] for x in active)
            if end-row[0] > duration:
                duration = end-row[0]
                selected = active.copy()
        if not duration:
            return None
        owners = [0]*4
        direct = later = 0
        for lane, (_, _, slot, owner, first, elapsed) in zip(self.reads, selected, strict=True):
            owners[owner] += 1
            direct += elapsed >= SSD_FLOOR
            # Stop at the next queue head, including an intervening SET.
            later += sum(t >= SSD_FLOOR for _, _, j, _, head, t in lane if j > slot and head == first)
        return dict(ns=duration, owners=owners, slots=[x[2] for x in selected],
                    direct=direct, later=later, begin=max(x[0] for x in selected))


def report(folder, order):
    # Require all recovery, phase, placement and controller checks, including
    # any unrecorded controls. Never select a subset of a failed comparison.
    results = []
    for trial in compare(folder, order):
        if "paired" not in trial:
            continue
        path = folder/trial["trial"]
        stream = verify(path/"stream.txt")
        replay = Paths(stream["live"]["rate"])
        pair = live_pair.inspect(path, stream, replay.observe, target=replay.target)
        check(pair == trial["paired"] and replay.counts[TARGET_NS]["late"] ==
              sum(w["late"] for w in pair["windows"]), "different owner or client evidence")
        peak = replay.peak
        if peak["elapsed"] >= TARGET_NS:
            w = max((w["worst"] for w in stream["capture"]["windows"] if w["worst"]),
                    key=lambda item: item["finish_ns"] - item["due_ns"])
            check(peak["last"] == w["slot"] and w["root_slot"] ==
                  (None if peak["carry"] else peak["first"]), "wrong queue head")
        results.append(dict(trial=trial["trial"], peak=peak, counts=replay.counts,
                            long_queues=len(replay.heads), overlap=replay.simultaneous(), poller=replay.poller))
    check(results, "need paired captures")
    return results


def tables(results):
    rows = ["| Trial | Threshold | Late GETs | Prior wait | Own time | Server | Data | SET head | GET head | Clipped |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for t in results:
        for threshold, c in t["counts"].items():
            label = "250 µs" if threshold == TARGET_NS else "47.186 ms"
            rows.append(f'| {t["trial"]} | {label} | {c["late"]:,} | {c["wait"]:,} | {c["own"]:,} | '
                        f'{c["server"]:,} | {c["data"]:,} | {c["set_head"]:,} | {c["get_head"]:,} | {c["clipped"]:,} |')
    rows.extend(["", "| Trial | Peak slot | Commands | SETs | Carry | Dispatch | Round trips | Span | Peak GET | Server | Data |",
                 "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"])
    for t in results:
        p = t["peak"]
        times = " | ".join(f"{p[k]/1e6:.3f}" for k in ("carry", "dispatch", "rtt", "span", "elapsed", "server", "data"))
        rows.append(f'| {t["trial"]} | {p["last"]} | {p["commands"]} | {p["sets"]} | {times} |')
    rows.extend(["", "| Trial | Queues with a long GET | All 20 reads in flight (ms) | Reads per owner | Long at overlap | Long behind |",
                 "|---|---:|---:|---|---:|---:|"])
    for t in results:
        g = t["overlap"]
        detail = (f'{g["ns"]/1e6:.3f} | {", ".join(map(str, g["owners"]))} | {g["direct"]} | {g["later"]}'
                  if g else "0 | — | — | —")
        rows.append(f'| {t["trial"]} | {t["long_queues"]} | {detail} |')
    if results[0].get("poller"):
        rows.extend(["", "| Trial | Slow reads | Target gaps | Target off CPU | Peak slot | Data ms | Gaps ms | Off CPU ms |",
                     "|---|---:|---:|---:|---:|---:|---:|---:|"])
        for t in results:
            p = t["poller"]
            w = p["peak"]
            detail = (f'{w["slot"]} | {w["data"]/1e6:.3f} | {w["gaps"]/1e6:.3f} | {w["inactive"]/1e6:.3f}'
                      if w else "— | — | — | —")
            rows.append(f'| {t["trial"]} | {p["slow"]:,} | {p["covered"]:,} | {p["inactive"]:,} | {detail} |')
        rows.extend(["", "| Trial | Request on peak path | Owner | Queue ms | Overlapping SETs | Active SET ms | Gaps ms | Off CPU ms |",
                     "|---|---|---:|---:|---:|---:|---:|---:|"])
        for t in results:
            q = t["poller"]["queue"]
            rows.append(f'| {t["trial"]} | {q["op"]} {q["slot"]} | {q["owner"]} | {q["ns"]/1e6:.3f} | '
                        f'{len(q["sets"])} | {q["active"]/1e6:.3f} | {q["gaps"]/1e6:.3f} | {q["inactive"]/1e6:.3f} |')
    return rows


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order")
    cli.add_argument("--json", action="store_true")
    args = cli.parse_args()
    results = report(args.folder, args.order)
    print(json.dumps(results, sort_keys=True) if args.json else "\n".join(tables(results)))
