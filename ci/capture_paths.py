# SPDX-License-Identifier: BUSL-1.1
"""Replay the read-only burst and measure delays spanning multiple socket visits."""
import argparse
import json
from bisect import bisect_right
from hashlib import sha256
from pathlib import Path

from durable_report import check
from read_interval_report import capture_tables, compare, prior_wait_ranges
from stream_check import TARGET_NS, fields, verify
from live_capture import NS, ROW, Row, cpu_mode, percentile, read_data

SSD_FLOOR = 47_185_920  # Lower edge of the original virtual SSD minute's GET p99 bin.


class Gaps:
    """Prefix sum of disjoint intervals. Clipping is exact at both boundaries."""
    def __init__(self, intervals):
        self.intervals = sorted(intervals)
        self.ends = [0]
        self.prefix = [0]
        for begin, end in self.intervals:
            check(self.ends[-1] <= begin < end, "invalid or overlapping worker gaps")
            self.ends.append(end)
            self.prefix.append(self.prefix[-1]+end-begin)

    def until(self, at):
        i = bisect_right(self.ends, at) - 1
        part = max(0, at-self.intervals[i][0]) if i < len(self.intervals) else 0
        return self.prefix[i] + part

    def elapsed(self, begin, end):
        return self.until(end) - self.until(begin)


def pollers(rows):
    # Retain only the longest observed gap between captured completions,
    # and only if that gap reaches the full deadline.
    raw = [[], []]
    for r in rows:
        if r.worker_end - r.worker_start >= TARGET_NS:
            raw[r.slot % 2].append((r.worker_start, r.worker_end))
    groups = [Gaps(g) for g in raw]
    overlap = sum(groups[1].elapsed(a, b) for a, b in groups[0].intervals)
    return groups, overlap


def replay(rows, rate):
    """Rebuild each FIFO from its real entry condition, including carry-in."""
    workers, overlap = pollers(rows)
    lanes = [None]*20
    paths = [None]*20
    peak = None
    hist = {k: [] for k in ("actual", "without_wait", "without_gaps", "no_dispatch")}
    long = inherited = direct = 0
    for r in rows:
        check(r.get, "need a GET-only capture")
        due = r.slot * NS // rate
        lane = r.slot % 20
        ready = max(due, r.previous)
        dispatch = r.sent - ready
        service = r.finish - r.sent
        gap = workers[lane % 2].elapsed(ready, r.finish)
        check(0 <= gap <= dispatch + service, "gap exceeds the available interval")
        if lanes[lane] is None:
            lanes[lane] = dict.fromkeys(hist, r.previous)
        ends = lanes[lane]
        check(ends["actual"] == r.previous, "missing preceding completion")
        for mode, cost in (("actual", dispatch + service), ("without_wait", dispatch + service),
                           ("without_gaps", dispatch + service - gap), ("no_dispatch", service)):
            start = due if mode == "without_wait" else max(due, ends[mode])
            ends[mode] = start + cost
            hist[mode].append(ends[mode] - due)
            check(ends[mode] <= r.finish, "increased completion time")
        check(ends["actual"] == r.finish, "replayed completion differs")
        elapsed = r.finish - due
        long += elapsed >= SSD_FLOOR
        inherited += ready - due >= SSD_FLOOR
        direct += r.finish - ready >= SSD_FLOOR

        if paths[lane] is None or ready == due:
            paths[lane] = dict(first=r.slot, due=due, carry=ready-due, commands=0, dispatch=0,
                               rtt=0, gap=0, max_cost=0)
        path = paths[lane]
        path["commands"] += 1
        path["dispatch"] += dispatch
        path["rtt"] += service
        path["gap"] += gap
        path["max_cost"] = max(path["max_cost"], dispatch + service)
        check(path["commands"] == (r.slot-path["first"])//20 + 1 and
              path["carry"] + path["dispatch"] + path["rtt"] - (due-path["due"]) == elapsed,
              "unbalanced backlog path")
        if peak is None or elapsed > peak["elapsed"]:
            peak = dict(path, last=r.slot, elapsed=elapsed, span=due-path["due"])
    totals = {k: dict(p99=percentile(values), late=sum(x >= TARGET_NS for x in values))
              for k, values in hist.items()}
    return dict(totals, peak=peak, long=long, inherited=inherited, direct=direct, overlap=overlap,
                gap_ns=[g.prefix[-1] for g in workers],
                max_gap=[max((b-a for a, b in g.intervals), default=0) for g in workers])


def inspect(log):
    stream = verify(log, timing=True)
    trace = stream["capture"]
    check(all(len(w["worker_gaps"]) == 2 for w in trace["windows"]), "need two pollers")
    data = read_data(log, trace["rows"], cpu_mode(trace))
    check(sha256(data).hexdigest() == trace["sha256"], "capture changed after verification")
    rows = [Row(*r) for r in ROW.iter_unpack(memoryview(data)[:trace["rows"]*ROW.size])]
    result = replay(rows, stream["live"]["rate"])
    check(result["actual"]["late"] == sum(w["late"] for w in trace["windows"])
          and result["without_wait"]["late"] == sum(w["late_without_wait"] for w in trace["windows"]),
          "inconsistent replay counts")
    return dict(result, trial=log.parent.name)


def stopped(folder):
    """Check completed restarts without inferring a mid-run write boundary."""
    from client_placement import verify as placement
    from drain_report import reconcile
    from reclaim_reads_report import DRAIN_MS, validate
    short = (folder/"7-F").is_dir()
    order = "FGGFGF" if short else "FGGF"
    fixture = (16000, 3000, 16, 4) if short else (16000, 16000, 150, 30)
    first, last = (7, 10) if short else (66, 68)
    failed = folder/("7-F" if short else "5-G")
    failure = [json.loads(line) for line in (failed/"failure.jsonl").read_text().splitlines()]
    check(failure[0]["phase"] == "run" and not (failed/"verified.json").exists() and
          "SET TCP receive timeout" in (failed/"timeout.txt").read_text() and
          not any(line.startswith(("CAPTURE ", "LOAD ")) for line in (failed/"stream.txt").read_text().splitlines()),
          "missing interrupted trial")
    check((failed/"interrupted.json").exists() == short and
          (b"CUT_SHA256 " in (failed/"stream.txt").read_bytes()) == short, "wrong interruption evidence")
    trials = []
    baseline = None
    for i, mode in enumerate(order, 1):
        path = folder/f"{i}-{mode}"
        row = json.loads((path/"verified.json").read_text())
        log = path/"stream.txt"
        stream = verify(log, deadlines=True, timing=True)
        timing = stream.pop("timing")
        plan = stream["live"]
        check((plan["count"], plan["rate"], stream["seconds"], plan["read_seconds"]) ==
              fixture and row["reclaim_idle_ms"] == DRAIN_MS and
              stream["pinned_cpus"] == placement(row["placement"], mode) and
              ("preparation" in stream) == (mode == "G") and ("capture" in stream) == (i in (3, 4)),
              "different workload or placement")
        identity = (row["load"], row["hashes"], row["initial"], row["placement"]["topology"], stream["digest"])
        if baseline is None:
            baseline = identity
        check(identity == baseline, "different images, client topology or workload")
        summary = validate(row, stream, False, settled=True, paced=True, extra_room=True)
        t = reconcile(dict(summary, trial=path.name, keys=plan["count"], seconds=stream["seconds"]), row)
        with log.open(encoding="ascii") as f:
            windows = [fields(l.split()[1:]) for l in f if l.startswith("WINDOW ")]
        bounds = prior_wait_ranges(windows, timing["late_gets"])
        t["selected"] = windows[first-1:last]
        if "preparation" in stream:
            t["preparation"] = stream["preparation"]
        if "capture" in stream:
            c = t["capture"] = stream["capture"]
            check((c["first"], c["last"]) == (first, last), "wrong observation interval")
            for w, extra in zip(c["windows"], timing["capture"], strict=True):
                low, high = bounds[w["second"]-1]
                check(low <= w["after_get"] + w["after_set"] <= high, "inconsistent prior waits")
                w.update(extra)
        t["overrun_ns"] = stream["phases"][0]["last_reply_ns"] - row["read_interval"]["samples"][0]["start_ns"]
        t["rpc_end_ns"] = row["read_interval"]["rpc_end_ns"]
        trials.append(t)
    if short:
        check(trials[0]["overrun_ns"] > 0, "expected replies after the first observation")
        cut = json.loads((failed/"interrupted.json").read_text())["recovered"]
        check(cut["checked"] == plan["count"] and not cut["complete"] and
              all(cut["live"][k] == v for k, v in plan.items()), "different interrupted workload")
    else:
        check(trials[2]["rpc_end_ns"] >= 90 * NS, "expected a late controller snapshot")
    return trials


def tables(results):
    yield "| Run | Observed p99 µs | Without prior wait µs | Replay without long poller gaps µs | Replay without dispatch work µs | GETs ≥47.186 ms | Prior wait alone | Current request alone |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for r in results:
        times = " | ".join(f'{r[k]["p99"]/1000:,.1f}' for k in ("actual", "without_wait", "without_gaps", "no_dispatch"))
        yield f'| {r["trial"]} | {times} | {r["long"]:,} | {r["inherited"]:,} | {r["direct"]:,} |'
    yield ""
    yield "| Run | First slot | Slowest slot | GETs in chain | Carried in ms | Dispatch ms | RTT ms | Scheduled span ms | Peak ms | Longest single step ms |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for r in results:
        p = r["peak"]
        times = " | ".join(f'{p[k]/1e6:,.3f}' for k in ("carry", "dispatch", "rtt", "span", "elapsed", "max_cost"))
        yield f'| {r["trial"]} | {p["first"]:,} | {p["last"]:,} | {p["commands"]:,} | {times} |'
    yield ""
    yield "| Run | Poller 0 gaps ms | Poller 1 gaps ms | Simultaneous ms | Longest gap on either ms | Gaps in peak chain ms |"
    yield "|---|---:|---:|---:|---:|---:|"
    for r in results:
        times = " | ".join(f'{x/1e6:,.3f}' for x in (*r["gap_ns"], r["overlap"], max(r["max_gap"]), r["peak"]["gap"]))
        yield f'| {r["trial"]} | {times} |'


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", help="comparison order or 'stopped' for the archived failed run")
    args = cli.parse_args()
    if args.order == "stopped":
        trials = stopped(args.folder)
        print(f"Incomplete comparison. {len(trials)} complete arms. No mid-run controller attribution.")
        print()
        print("\n".join(capture_tables(trials)))
        print()
    else:
        trials = compare(args.folder, args.order)
    logs = [args.folder/t["trial"]/"stream.txt" for t in trials if "capture" in t]
    check(logs, "no captures")
    print("\n".join(tables([inspect(log) for log in logs])))
