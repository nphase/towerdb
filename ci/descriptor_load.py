# SPDX-License-Identifier: BUSL-1.1
"""Compare exact sliding descriptor totals to bounds from 10 ms progress counters."""
from itertools import groupby
from pathlib import Path
import sys

from descriptor_impact import sources
from durable_report import check

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from write_progress import LIMIT, Q, burst_bounds


def measured(completions, ms):
    """Include full command durations by callback in a half-open interval."""
    bins = []
    for tick, entries in groupby(completions, key=lambda x: x[0]//Q):
        durations = [ns for _, ns in entries]
        bins.append((tick, len(durations), sum(durations)))
    bounds = burst_bounds(bins, ms)
    left = total = best = 0
    for end, ns in completions:
        total += ns
        while end-completions[left][0] >= ms*1000000:
            total -= completions[left][1]
            left += 1
        best = max(best, total)
    lo, hi = bounds["lower"]["ns"], bounds["upper"]["ns"]
    check(lo <= best <= hi, "bucket limits exclude actual burst")
    return best, lo, hi


def loads():
    for run, item in enumerate(sources(), 5):
        limit = item["trace"]["storage"]["seconds"]*10**9
        pages = item["row"]["info"].get("scratch_descriptor_pages", 2)
        owners = []
        for o in item["commands"]:
            times = [(b, b-a) for a, b in o["intervals"]]
            check(times == sorted(times) and len(times) == o["descriptor"][0] and
                  all(0 <= b < limit and ns >= LIMIT for b, ns in times), "incorrect descriptor coverage")
            owners.append(times)
        check(len(owners) == 4, "incomplete owner trace")
        combined = sorted(t for group in owners for t in group)
        def peaks(ms):
            return max(measured(group, ms) for group in owners), measured(combined, ms)[0]
        yield run, pages, peaks(240), peaks(1000)


def table(rows):
    yield "| SSD run | Pages | Owner 240 ms | Bounds for that owner | All 240 ms | Owner 1 s | All 1 s |"
    yield "|---:|---:|---:|---:|---:|---:|---:|"
    for run, pages, ((short, lo, hi), all_short), ((long, _, _), all_long) in rows:
        yield (f"| {run} | {pages} | {short/1e6:.3f} | {lo/1e6:.3f}–{hi/1e6:.3f} | "
               f"{all_short/1e6:.3f} | {long/1e6:.3f} | {all_long/1e6:.3f} |")


if __name__ == "__main__":
    print("\n".join(table(loads())))
