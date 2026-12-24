# SPDX-License-Identifier: BUSL-1.1
"""Reconcile all cache comparisons and reject missing or contradictory evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import random
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import protect_report as report


def rejects(row, group, fn):
    altered = deepcopy(row)
    fn(altered)
    try:
        report.validate(altered, group, 0, 512 if group else 128)
    except ValueError:
        return
    raise AssertionError("inconsistent cache receipt accepted")


def bump(obj, k):
    obj[k] += 1


with redirect_stdout(StringIO()) as output:
    report.report()
doc = (ROOT/"docs/protect-cache.md").read_text()
tables = output.getvalue().strip().split("\n\n")
assert len(tables) == 5 and all(t in doc for t in tables)

minute = report.read(report.ARCHIVE/"minute"/"protect-group-1")
short = report.read(report.ARCHIVE/"short"/"protect-0-128-4-1")
for row, group in [(minute, True), (short, False)]:
    for k in ("protect_cache", "cache_page_misses", "cache_mib", "pages_read", "storage_refusals"):
        rejects(row, group, lambda r: bump(r["info"], k))
    for k in ("cached_gets", "ring_relocated_pages", "commit_generations", "async_commits",
              "nvme_read_commands", "ring_wraps", "unplanned_gets"):
        rejects(row, group, lambda r: bump(r["owners"][1] if group else r["info"], k))
    for k in ("num_read_ops", "bytes_read", "bytes_written"):
        rejects(row, group, lambda r: bump(r["device"][k], 3) if group else bump(r["device"], k))
    rejects(row, group, lambda r: bump(r["windows"][0], "late"))
    rejects(row, group, lambda r: bump(r["GET_HOT_SUM"], "elapsed_ns"))
    rejects(row, group, lambda r: bump(r, "checked"))
rejects(minute, True, lambda r: bump(r["HISTORY"], "updated_gets"))
rejects(minute, True, lambda r: bump(r["verified"], 1))
rejects(minute, True, lambda r: bump(r["recovery_bytes"], 2))
rejects(minute, True, lambda r: bump(r["owners"][2], "nvme_flush_commands"))
rejects(short, False, lambda r: bump(r, "cold_seastar"))
rejects(short, False, lambda r: bump(r, "reopened"))
assert report.prior_bound(minute) == 8151


def window(items):
    # Each synthetic exchange has prior, other dispatch and reply ns.
    elapsed = sorted(sum(t) for t in items)
    dispatch = sorted(a+b for a,b,_ in items)
    n = len(items)
    return dict(gets=n, late=sum(x >= report.TARGET for x in elapsed),
                max_ns=elapsed[-1], p999_ns=elapsed[-1-n//1000],
                p99_ns=elapsed[-1-n//100], dispatch_p99_ns=dispatch[-1-n//100])


# Include exact rank boundaries, waits just below and at the cut, and
# dispatch dominated by work other than waiting for a previous reply.
rng = random.Random(7153)
floor = report.FLOOR
for odds in (0, 1, 10, 12, 75, 1000):
    for span in (100, floor, 2*floor):
        samples, windows = [], []
        for count in (1, 99, 100, 259, 999, 1000, 2048):
            events = [(rng.choice([floor-1, floor, 3*floor]) if rng.randrange(1000) < odds
                       else rng.choice([0, 0, 5000]), rng.randrange(span), rng.randrange(300000))
                      for _ in range(count)]
            windows.append(window(events))
            second = dict(windows[-1],blocked_ns=sum(a for a,_,_ in events),
                          other_ns=sum(b for _,b,_ in events))
            assert 0 <= report.window_bound(second) <= sum(a >= floor for a,_,_ in events)
            samples.extend(events)
        get = window(samples)
        get["samples"] = len(samples)
        waiting = dict(after_get=sum(a > 0 for a,_,_ in samples), after_set=0,
                       blocked_ns=sum(a for a,_,_ in samples), other_ns=sum(b for _,b,_ in samples))
        estimate = report.prior_bound(dict(windows=windows, GET=get, DISPATCH=waiting))
        assert 0 <= estimate <= sum(a >= floor for a,_,_ in samples)
        if odds == 1000 and span == 100:
            assert estimate > 0
