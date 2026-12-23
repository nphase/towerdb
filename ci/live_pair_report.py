# SPDX-License-Identifier: BUSL-1.1
"""Replay the queues leading to late GETs without aligning two hosts' clocks."""
import argparse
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


class Paths:
    def __init__(self, rate):
        self.rate = rate
        self.lanes = [None] * 20
        self.peak = None
        self.reads = [[] for _ in range(20)]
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
                                   ns=server, stages=parts)
        check(path["carry"] + path["dispatch"] + path["rtt"] - path["span"] == path["elapsed"],
              "unbalanced client queue")
        if not r.get:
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
        pair = live_pair.inspect(path, stream, replay.observe)
        check(pair == trial["paired"] and replay.counts[TARGET_NS]["late"] ==
              sum(w["late"] for w in pair["windows"]), "different owner or client evidence")
        peak = replay.peak
        if peak["elapsed"] >= TARGET_NS:
            w = max((w["worst"] for w in stream["capture"]["windows"] if w["worst"]),
                    key=lambda item: item["finish_ns"] - item["due_ns"])
            check(peak["last"] == w["slot"] and w["root_slot"] ==
                  (None if peak["carry"] else peak["first"]), "wrong queue head")
        results.append(dict(trial=trial["trial"], peak=peak, counts=replay.counts,
                            long_queues=len(replay.heads), overlap=replay.simultaneous()))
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
    return rows


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order")
    cli.add_argument("--json", action="store_true")
    args = cli.parse_args()
    results = report(args.folder, args.order)
    print(json.dumps(results, sort_keys=True) if args.json else "\n".join(tables(results)))
