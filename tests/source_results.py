# SPDX-License-Identifier: BUSL-1.1
"""Reproduce source timings, including boundary handling and rank tests."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
from random import Random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from source_report import PHASES, read, report, stages, validate, verify_schedule
import queue_exposure
import serial_backlog
import slow_read_windows


def reject(function, *args):
    try:
        function(*args)
    except ValueError:
        return
    raise AssertionError("invalid source trial accepted")


# Exclude pre-measurement turns, partial turns and both kinds of expiry.
sample = [("C", (0, 1, 1, 2, 3)), ("C", (3, 4, 5, 6, 8)), ("C", (8, 9, 10, 11, 12)),
          ("X", (12, 13, 13, 14, 14)), ("E", (14, 15, 16, 17, 18)),
          ("C", (18, 19, 20, 22, 26)), ("C", (26, 30, 32, 35, 38))]
record = stages([sample]*4, 8, 26)
assert record["owners"] == [[2, 2]]*4
assert [record[k]["ns"] for k in PHASES] == [8, 8, 12, 20]
assert record["total"]["ns"] == 48 and record["total"]["p99"] == 8
assert stages([sample]*4, 7, 25)["owners"] == [[1, 2]]*4
reject(stages, [sample]*3, 7, 25)
reject(stages, [sample]*4, 25, 25)
reject(stages, [[("C", (1, 4, 2, 5, 6))]]*4, 1, 7)

rng = Random(3479)
for n in (1, 24, 25, 26, 100, 203):
    turns, samples = [], {k: [] for k in (*PHASES, "total")}
    for _ in range(4):
        t, jobs = 0, []
        for _ in range(n):
            times = [t]
            for name in PHASES:
                duration = rng.randint(0, 1500000)
                samples[name].append(duration)
                t += duration
                times.append(t)
            samples["total"].append(t-times[0])
            jobs.append(("C", times))
        turns.append(jobs)
    test = stages(turns, 0, 10**12)
    for name, values in samples.items():
        values.sort()
        assert test[name] == dict(count=4*n, ns=sum(values), p50=values[2*n-1],
                                  p99=values[(99*4*n+99)//100-1], high=max(values),
                                  ms=sum(v >= 1000000 for v in values))



repo = root/"docs/results"
items = read(repo/"gce-source.jsonl")
timings = read(repo/"gce-source-timing.jsonl")
exposures = read(repo/"gce-source-exposure.jsonl")
chains = read(repo/"gce-source-backlog.jsonl")
reads = read(repo/"gce-source-slow-reads.jsonl")
article = (root/"docs/reclaim-reads.md").read_text()
for fn, records in [(report, timings), (queue_exposure.report, exposures),
                    (serial_backlog.report, chains), (slow_read_windows.report, reads)]:
    with redirect_stdout(StringIO()) as output:
        fn(items, records)
    assert output.getvalue().strip() in article
    reject(fn, items, records[::-1])
    reject(fn, items, records[:-1])

reject(verify_schedule, items[1:])
reject(verify_schedule, items[::-1])
for key, value in (("ring_async_reads_saved", 0), ("ring_async_reads", 0),
                   ("ring_reclaim_read_pages", 10**12), ("ring_reclaim_reused_pages", 1)):
    item = deepcopy(items[1])
    item["row"]["info"]["owners"][0][key] = value
    reject(verify_schedule, [items[0], item]+items[2:])
for key in ("coalesce_reclaim_reads", "reclaim_probes", "reclaim_pause_us"):
    item = deepcopy(items[0])
    item["row"]["info"][key] = 1
    reject(verify_schedule, [item]+items[1:])
for name in (*PHASES, "total"):
    for key, wrong in (("ms", -1), ("p99", 10**15), ("count", 0)):
        bad = deepcopy(timings[0])
        bad[name][key] = wrong
        reject(validate, items[0], bad)
    bad = deepcopy(timings[0])
    bad[name]["ns"] += 1
    reject(validate, items[0], bad)
bad = deepcopy(timings[1])
bad["owners"][0][1] += 1
reject(validate, items[1], bad)
reject(validate, items[0], timings[1])
