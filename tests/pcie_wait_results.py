# SPDX-License-Identifier: BUSL-1.1
"""Check queue subtraction against individual GETs including histogram boundaries."""
from copy import deepcopy
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from dispatch_report import percentile
from pcie_staging import SOURCE
from pcie_tail import guarded_runs, retransmit_counts, retransmission_report
from pcie_wait import controls, dispatch_bound, dispatch_report, exceeding, interval, misses, report


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid input accepted")


def summarize(seconds):
    result = []
    elapsed, rtts = [], []
    for i, rows in enumerate(seconds, 1):
        times = sorted(map(sum, rows))
        rt = sorted(r for b, o, r in rows)
        result.append(dict(second=i, gets=len(rows), p99_ns=percentile(times, 9900),
                           p999_ns=percentile(times, 9990), max_ns=times[-1],
                           rtt_p99_ns=percentile(rt, 9900), blocked_ns=sum(b for b, o, r in rows),
                           other_ns=sum(o for b, o, r in rows)))
        elapsed.extend(times)
        rtts.extend(rt)
    return dict(plan=dict(seconds=len(seconds)), windows=result,
                GET=dict(samples=len(elapsed), p99_ns=percentile(sorted(elapsed), 9900),
                         rtt_p99_ns=percentile(sorted(rtts), 9900), max_ns=max(elapsed)),
                DISPATCH={k: sum(w[k] for w in result) for k in ("blocked_ns", "other_ns")},
                GET_SUM=dict(elapsed_ns=sum(elapsed), dispatch_ns=sum(elapsed)-sum(rtts), rtt_ns=sum(rtts)))


def check_ranks(seconds):
    row = summarize(seconds)
    # Treat a subset as a GET class with no per-class budget counters.
    # Compare against individual timestamps, selecting by dispatch rank.
    for step in (1, 3):
        group = [entry for second in seconds for entry in second][::step]
        group.sort(key=lambda t: t[0]+t[1], reverse=True)
        times = sorted(map(sum, group))
        g = dict(samples=len(group), max_ns=times[-1], p99_ns=percentile(times, 9900),
                 dispatch_p99_ns=percentile(sorted(b+o for b, o, r in group), 9900))
        for wait in (1, 1024, 250000, 40_000_000):
            floor, count, _, minimum = dispatch_bound(g, row["windows"], wait)
            assert all(b+o >= floor for b, o, r in group[:count])
            assert minimum <= sum(b >= wait for b, o, r in group[:count])
    for pct in (0, 1, 25, 50, 75, 90, 99, 100):
        lo, hi = interval(row, pct)
        total = []
        for window, rows in zip(row["windows"], seconds, strict=True):
            actual = sorted(100*sum(x)-pct*x[0] for x in rows)
            total.extend(actual)
            for t in (0, lo, hi, hi-1, actual[-1]//100, actual[-1]//100-1):
                assert sum(v > 100*t for v in actual) <= exceeding(window, t, pct)
        assert 100*lo <= sorted(total)[-(len(total)//100)-1] <= 100*hi


rng = random.Random(5748)
choices = (0, 1, 1023, 1024, 1025, 2047, 2048, 249999, 250000, 47185920)
check_ranks([[(20, 2, 100)]*17])
for size in (100, 101, 999, 1000, 1001, 13600):
    check_ranks([[(rng.choice(choices), rng.randrange(2500), rng.choice(choices)) for _ in range(size)],
                 [(0, 0, 1025)]*100, [(47185920, 2, 1)]*137])
# Put all RTT outliers on low original ranks, away from the largest prior waits.
check_ranks([[(8000000, 1, 1)]*10 + [(0, 0, 250000)]*10 + [(0, 2, 1024)]*980])
check_ranks([[(1, 0, 0)]*100])  # zero remaining time after full subtraction
reject(interval, summarize([[(0, 0, 0)]*100]), 100)  # no measured latency

original = json.loads(SOURCE.read_text())
assert retransmit_counts(original) == (0,0)
for k in ("elapsed_ns","server_elapsed_ns","server_retransmits","client_retransmits"):
    reject(retransmit_counts,dict(original,**{k:-1}))
reject(retransmit_counts,dict(original,kernels=dict.fromkeys(("server","client"),"a"*64)))
runs = list(guarded_runs(SOURCE.parent))
assert len(runs) == 185 and sum(r["checked"] for r in runs) == 10730000
assert sum(len(r["windows"]) == 240 for r in runs) == 4
minutes = [r for r in runs if len(r["windows"]) == 60]
assert len(minutes) == 177 and sum(r["info"]["cache_mib"] == 0 for r in minutes) == 149
deadlines = [(*misses(r),r["GET"]["samples"]//100) for r in minutes]
assert [(rtt, scheduled) for rtt, scheduled,n in deadlines if rtt <= n < scheduled] == [(7406, 9696)]
assert sum(rtt > n for rtt, _,n in deadlines) == 166
assert sum(scheduled > n for _, scheduled,n in deadlines) == 167
assert min(rtt for rtt, _,n in deadlines if rtt > n) == 11046
assert all(misses(r)[0] > r["GET"]["samples"]//100 for r in minutes if not r["info"]["cache_mib"])
severe = [r for r in minutes if r["GET"]["p99_ns"] >= 47_185_920]
assert len(severe) == 11 and sum("ahead" in r["case"] for r in severe) == 7
assert "\n".join(retransmission_report(original,SOURCE.parent)) in (repo/"docs/remote-ssd.md").read_text()
assert dispatch_bound(original["GET"], original["windows"], 40_000_000) == (
    46465024, 8161, 794400598, 8039)
assert "\n".join(dispatch_report(original)) in (repo/"docs/ssd-waits.md").read_text()
for field in ("GET_4096", "GET_MISS"):
    bad = deepcopy(original)
    bad[field]["samples"] -= 1
    reject(list, dispatch_report(bad))
    bad = deepcopy(original)
    bad[field]["dispatch_p99_ns"] = bad[field]["max_ns"] + 1
    reject(list, dispatch_report(bad))
assert interval(original, 100) == (934912, 4672712)
assert interval(original, 0) == (47185920, 47251455)
assert misses(original) == (754936, 762359)
assert [sum(exceeding(w, t, 100) for w in original["windows"])
        for t in (4672711, 4672712, 5000000, 47185919)] == [8161, 8160, 2495, 1114]
assert len(list(controls())) == 18
for fraction in (-1, 101, .9, True):
    reject(interval, original, fraction)
for field in ("other_ns", "blocked_ns", "max_ns", "gets"):
    bad = deepcopy(original)
    bad["windows"][1][field] = -1
    reject(interval, bad, 100)
bad = deepcopy(original)
bad["GET_LATE"]["both"] += 1
reject(misses, bad)
assert "\n".join(report(original)) in (repo/"docs/ssd-waits.md").read_text()
