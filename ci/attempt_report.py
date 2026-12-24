# SPDX-License-Identifier: BUSL-1.1
"""Reconcile nonblocking TLS attempts with prepared work, the server send and recovered data."""
from bisect import bisect_right
from collections import Counter
import json
from pathlib import Path
import sys

from read_interval_report import compare
from capture_paths import Gaps, SSD_FLOOR
from durable_report import check
from live_capture import KINDS, NS, attempt, read_data, size
import live_pair
from reply_gaps import Clocks
from request_delivery import RATE_ERROR
from stream_check import TARGET_NS

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/attempt-cpu"
ORDERS = ("GTTGTGGT", "TGGTGTTG")


class Poller:
    """Only the longest transfer attempt per request is retained with endpoints."""
    def __init__(self, peaks):
        self.peaks = sorted(peaks, key=lambda p: (p.start, p.stop))
        self.ends = []
        end = 0
        for p in self.peaks:
            check(end <= p.start <= p.stop and 0 <= p.active <= p.stop-p.start-p.off and p.off >= 0,
                  "overlapping or inconsistent attempts")
            self.ends.append(p.stop)
            end = p.stop

    def overlap(self, begin, end):
        # Each partial overlap pays for *all* possible CPU time outside it.
        # The same rule applies separately to the off-CPU lower bound.
        i = bisect_right(self.ends, begin)
        wall = active = off = retry = 0
        while i < len(self.peaks) and self.peaks[i].start < end:
            p = self.peaks[i]
            inside = min(end, p.stop)-max(begin, p.start)
            outside = p.stop-p.start-inside
            wall += inside
            active += max(0, p.active-outside)
            off += max(0, p.off-outside)
            if p.kind >= 2:
                retry += max(0, p.active-outside)
            i += 1
        check(0 <= retry <= active <= wall-off <= end-begin, "impossible clipped attempt times")
        return wall, active, off, retry


def exposure(rows, rate):
    clock = Clocks(([r.sent for r, s, p in rows], [r.finish for r, s, p in rows],
                    [s.admitted for r, s, p in rows], [s.ready for r, s, p in rows], None), RATE_ERROR)
    workers = [Poller(p for r, s, p in rows if r.slot % 2 == i) for i in range(2)]
    totals = Counter()
    for r, s, p in rows:
        duration = p.stop-p.start
        totals["max"] = max(totals["max"], duration)
        if duration >= TARGET_NS:
            totals["long"] += 1
            totals["retry"] += p.kind >= 2
            totals["charged"] += p.active >= TARGET_NS
            totals["off"] += p.off >= TARGET_NS
        if not r.get:
            continue
        due = r.slot*NS//rate
        totals["slow"] += r.finish-due >= SSD_FLOOR
        totals["prior"] += r.previous-due >= SSD_FLOOR
        # Before sending, and during a gap in checking a completed
        # request write, all concurrent attempts belong to other sockets.
        for phase, begin, end in (("dispatch", max(due, r.previous, r.prepared), r.sent),
                                  ("reply", max(r.written, r.away_start, clock.latest(s.sent)), r.away_end)):
            if end-begin < TARGET_NS:
                continue
            totals[phase] += 1
            for name, ns in zip(("wall", "active", "off", "retry"), workers[r.slot % 2].overlap(begin, end)):
                totals[phase+"_"+name] += ns >= TARGET_NS
    check(totals["prior"] <= totals["slow"], "impossible queue delay")
    return totals


def common_windows(left, right):
    """Intersect two sorted, nonoverlapping interval lists."""
    i = j = 0
    while i < len(left) and j < len(right):
        a, b = left[i]
        c, d = right[j]
        if max(a, c) < min(b, d):
            yield max(a, c), min(b, d)
        i += b <= d
        j += d <= b


def simultaneous(rows, target, rate):
    # A single captured interval per command, so this understates overlap.
    polls = [Gaps((p.start, p.stop) for r, s, p in rows if r.slot % 2 == i and p.stop-p.start >= TARGET_NS)
             for i in range(2)]
    both = list(common_windows(polls[0].intervals, polls[1].intervals))
    triple = Gaps(common_windows(both, target.intervals))
    totals = Counter(triple_ns=triple.prefix[-1], longest_ns=max((b-a for a, b in triple.intervals), default=0))
    for r, s, p in rows:
        if p.stop-p.start >= TARGET_NS:
            overlap = target.elapsed(p.start, p.stop)
            totals["target"] += overlap >= TARGET_NS
            totals["target_charged"] += p.active-(p.stop-p.start-overlap) >= TARGET_NS
            totals["triple"] += triple.elapsed(p.start, p.stop) >= TARGET_NS
        due = r.slot*NS//rate
        if r.get and r.finish-due >= SSD_FLOOR:
            totals["slow_triple"] += triple.elapsed(due, r.finish) >= TARGET_NS
    return totals


def detail(path, stream, paired, kernels):
    trace = stream["capture"]
    check(trace["first"] == 1 and trace["last"] == stream["seconds"] and "attempt_cpu" in trace
          and all(len(w["worker_gaps"]) == 2 for w in trace["windows"])
          and trace["rows"] == stream["commands"] and "poller" in paired, "need full client and server traces")
    raw = read_data(path/"stream.txt", trace["rows"], 2)
    tail = memoryview(raw)[size(trace["rows"], 1):]
    records, gaps = [], []

    def local(origin, trace):
        # The server, target and client share Linux CLOCK_MONOTONIC
        # only on the same kernel. Never align clocks between hosts.
        if kernels["server"] == kernels["client"]:
            offset = origin-stream["start_ns"]
            gaps.extend((max(0, a+offset), b+offset) for a, b, cpu in trace["gaps"] if b+offset > 0)

    # live_pair checks the same command on both hosts and both trace digests.
    def collect(r, s, parts):
        check(r.slot == len(records), "nonconsecutive slot")
        _, peak = attempt(tail, r.slot, r)
        records.append((r, s, peak))

    check(live_pair.inspect(path, stream, collect, target=local) == paired, "different matched traces")
    group = trace["attempt_cpu"]["groups"]
    check(len(records) == trace["rows"] and sum(group[k]["calls"] for k in KINDS) ==
          sum(r.calls for r, s, p in records), "different TLS attempt counts")
    totals = exposure(records, stream["live"]["rate"])
    if kernels["server"] == kernels["client"]:
        start = stream["start_ns"]
        check(all(r.sent <= s.admitted-start <= s.ready-start <= r.finish for r, s, p in records),
              "invalid shared client and server clock")
        totals.update(simultaneous(records, Gaps(gaps), stream["live"]["rate"]))
    totals["uncertain"] = trace["attempt_cpu"]["uncertain"]
    for k in KINDS:
        for name, value in group[k].items():
            totals[("retry_" if k.endswith("_retry") else "transfer_")+name] += value
    return totals


def report(root, order):
    check(order in ORDERS, "need all four traced runs and all four controls")
    results = []
    # This also checks the schedule, initial images, client placement,
    # read-only boundaries, all 5,400 writes per trial and every cold restart.
    for i, t in enumerate(compare(root, order), 1):
        path = root/t["trial"]
        saved = json.loads((path/"verified.json").read_text())
        stream = saved["recovered"]
        plan = stream["live"]
        check((plan["count"], plan["rate"], plan["read_seconds"], stream["seconds"]) == (16000, 3000, 4, 16)
              and t["sets"] == 5400 and stream["checked"] == 16000
              and ("paired" in t) == (i in (3, 4, 7, 8)) and len(stream["pinned_cpus"]) == 3,
              "unexpected comparison")
        item = {k: t[k] for k in ("trial", "p99_ms", "rtt_p99_ms", "dispatch_p99_ms", "late", "missed")}
        item["pass"] = stream["deadlines"]["meets_get_p99"]
        if "paired" in t:
            item["trace"] = detail(path, stream, t["paired"], saved["kernels"])
        results.append(item)
    return results


def summary(series):
    """Pool counts, never percentiles, across both balanced orders."""
    totals = Counter()
    for order, runs in zip(ORDERS, series, strict=True):
        check([r["trial"] for r in runs] == [f"{i}-{k}" for i, k in enumerate(order, 1)], "wrong trial order")
        for i in range(0, 8, 2):
            g, t = sorted(runs[i:i+2], key=lambda x: x["trial"][-1])
            check(("trace" in g) == ("trace" in t), "unmatched capture")
            label = "traced" if "trace" in g else "plain"
            totals[label+"_priority_wins"] += t["p99_ms"] < g["p99_ms"]
        for r in runs:
            totals["passes"] += r["pass"]
            totals["missed"] += r["missed"]
            totals["late"] += r["late"]
            for k, v in r.get("trace", {}).items():
                totals[k] = max(totals[k], v) if k in ("max", "longest_ns") else totals[k]+v
    return totals


def tables(runs):
    yield "| Trial | Traced | GET p99 ms | Dispatch p99 ms | RTT p99 ms | Late GETs | Missed seconds |"
    yield "|---|---|---:|---:|---:|---:|---:|"
    for r in runs:
        mode = "yes" if "trace" in r else "no"
        yield (f'| {r["trial"]} | {mode} | {r["p99_ms"]:.3f} | {r["dispatch_p99_ms"]:.3f} | '
               f'{r["rtt_p99_ms"]:.3f} | {r["late"]:,} | {r["missed"]} |')
    traced = [(r["trial"], r["trace"]) for r in runs if "trace" in r]
    yield ""
    yield "| Trial | Retries | Retry wall ms | Charged ms | Off ms | Transfers | Transfer wall ms | Charged ms | Off ms | Clock conflicts |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for name, t in traced:
        fields = []
        for kind in ("retry_", "transfer_"):
            fields.append(f'{t[kind+"calls"]:,}')
            fields.extend(f'{t[kind+k]/1e6:,.3f}' for k in ("wall", "active", "off"))
        yield "| " + " | ".join([name, *fields, str(t["uncertain"])]) + " |"
    yield ""
    yield "| Trial | Longest ms | Long attempts | Retries | Charged | Off | GETs ≥47.186 ms | Prior reply ≥47.186 ms |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for name, t in traced:
        detail = " | ".join(f'{t[k]:,}' for k in ("long", "retry", "charged", "off", "slow", "prior"))
        yield f'| {name} | {t["max"]/1e6:.3f} | {detail} |'
    yield ""
    yield "| Trial | GET phase | Delayed | Other attempt | Charged | Off | Retry charged |"
    yield "|---|---|---:|---:|---:|---:|---:|"
    for name, t in traced:
        for phase in ("dispatch", "reply"):
            detail = " | ".join(f'{t[phase+k]:,}' for k in ("", "_wall", "_active", "_off", "_retry"))
            yield f"| {name} | {phase} | {detail} |"
    if all("triple_ns" in t for name, t in traced):
        yield ""
        yield "| Trial | Target gap | Charged in gap | Both workers in gap | Shared ms | Longest shared ms | Slow GETs overlapping |"
        yield "|---|---:|---:|---:|---:|---:|---:|"
        for name, t in traced:
            yield (f'| {name} | {t["target"]:,} | {t["target_charged"]:,} | {t["triple"]:,} | '
                   f'{t["triple_ns"]/1e6:.3f} | {t["longest_ns"]/1e6:.3f} | {t["slow_triple"]:,} |')


if __name__ == "__main__":
    if len(sys.argv) == 3:
        print("\n".join(tables(report(Path(sys.argv[1]), sys.argv[2]))))
    else:
        series = [report(ARCHIVE/order, order) for order in ORDERS]
        for runs in series:
            print("\n".join(tables(runs)))
        print(json.dumps(summary(series), sort_keys=True))
