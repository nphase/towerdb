# SPDX-License-Identifier: BUSL-1.1
"""Compare exact sliding descriptor totals to bounds from 10 ms progress counters."""
from functools import lru_cache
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


@lru_cache(maxsize=14)
def calendar(case):
    """Select the busiest eight whole seconds by sum of fully contained intervals."""
    from cycle_report import timeline_order
    check(case in timeline_order(), "unknown timeline")
    run = int(case.split("-")[1].removeprefix("dpulsetime").removesuffix("w4"))
    if not run:
        return dict(run=0, offset=0, pages=0, windows=[[] for _ in range(4)])
    item = sources()[run-5]
    names = ("writetrace1", "writetrace2", "rotate2trace1", "rotate512trace1", "rotate512trace2", "rotate2trace2")
    check(item["run"] == names[run-5], "wrong source minute")
    streams = [o["intervals"] for o in item["commands"]]
    seconds = item["trace"]["storage"]["seconds"]
    def load(start):
        return sum(b-a for v in streams for a, b in v if start <= a and b <= start+8*10**9)
    offset = max(range(0, (seconds-7)*10**9, 10**9), key=load)
    windows = [[(a-offset, b-offset) for a, b in v if offset <= a and b <= offset+8*10**9]
               for v in streams]
    check(len(windows) == 4 and max(map(len, windows)) <= 632 and
          all(a < b and b-a >= LIMIT for v in windows for a, b in v) and
          all(t <= u for v in windows for (_, t), (u, _) in zip(v, v[1:])), "bad source intervals")
    return dict(run=run, offset=offset, pages=item["row"]["info"].get("scratch_descriptor_pages", 2),
                windows=windows)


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
