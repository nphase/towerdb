# SPDX-License-Identifier: BUSL-1.1
"""Keep the delayed cases, array schedule and unsuccessful trials in the report."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from mget_report import inspect, report
from mget_watch import counts, report as matched_report, verify as verify_watch

results = repo/"docs/results"
delay = (results/"docker-mget-delay.txt").read_text().splitlines()
labels = [(runtime, str(enabled), str(n))
          for runtime, enabled in (("native", 0), ("native", 1), ("seastar", 1), ("seastar", 0))
          for n in (7, 9, 10, 14, 15)]
assert len(delay) == 21 and delay[-1].split()[0] == "COLD_GET"
assert int(delay[-1].split()[1]) >= 45_000_000
for line, expected in zip(delay, labels):
    tag, runtime, enabled, n, miss, total = line.split()
    assert tag == "ARRAY" and (runtime, enabled, n) == expected
    assert 0 < int(miss) < int(total)
    assert (int(miss) < 100_000_000) == bool(int(enabled))
    assert int(total) >= 250_000_000
    assert (int(total) >= 500_000_000) == (enabled == "1" and n == "14")


def reject(fn, data):
    try:
        with redirect_stdout(StringIO()):
            fn(data)
    except ValueError:
        return
    raise AssertionError("altered MGET evidence accepted")


rows = [json.loads(s) for s in (results/"docker-mget-load.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo/"docs/async-mget.md").read_text()
# Keep the severe backlog and the two long companion requests visible.
worst = max(rows, key=lambda r: r["GET"]["p99_ns"])
assert worst is rows[4] and worst["GET"]["p99_ns"] > 2_600_000_000
assert max(w["backlog"] for w in worst["windows"]) == 35700
assert worst["DISPATCH"]["blocked_ns"] > .99 * worst["GET_SUM"]["elapsed_ns"]
times = worst["arrays"]["times"]
assert next(i for i, (_, elapsed) in enumerate(times) if elapsed > 10_000_000) == 56
assert [round((d-s)/1e6, 2) for s, d in times[78:80]] == [449.77, 405.80]
assert times[80][0] > 1_160_000_000
reject(report, rows[:4])
reject(report, rows[::-1])
for field, value in (("mgets", 299), ("mget_reads", 4799), ("mget_collisions", 1),
                     ("mget_shared", 1), ("accepted", 100), ("gets_during_mget", 999999)):
    bad = deepcopy(rows[1])
    bad["info"]["owners"][0][field] = value
    reject(inspect, bad)
for path, field, value in ((["info"], "async_mget", 0), (["arrays", "ids", 0], 0, -1),
                           (["arrays", "times"], 5, [1, 0]), (["arrays"], "times", []),
                           (["sha256"], "arrays", "a"*64), ([], "reopened", 0)):
    bad = deepcopy(rows[1])
    target = bad
    for part in path:
        target = target[part]
    target[field] = value
    reject(inspect, bad)

# Compare the corrected fixture separately from the original mixed limits.
matched = [json.loads(s) for s in (results/"docker-mget-matched.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    matched_report(matched)
assert table.getvalue().strip() in (repo/"docs/async-mget.md").read_text()
assert all(r["GET"]["p99_ns"] >= 250_000 and not r["CAPACITY"]["refused"] for r in matched)
assert all(r["arrays"]["socket_owner"] == 2 for r in matched)
assert all(r["DISPATCH"]["blocked_ns"] > .99*r["GET_SUM"]["elapsed_ns"]
           for r in matched if "exchanges" not in r)
assert round(matched[6]["LOAD"]["drain_ns"]/1e9, 2) == 14.10
assert max(w["backlog"] for w in matched[7]["windows"]) == 106058
stats = [counts(r) for r in matched if "exchanges" in r]
assert [s[2] for s in stats] == [0, 10, 0, 20]
assert sum(s[3] for s in stats) == 3481 and sum(s[-1] for s in stats) == 2028
reject(matched_report, rows)
reject(matched_report, matched[:-1])
for k, v in (("mtls_pending_limit", 512), ("mtls_authenticated", 21), ("mtls_limit_refused", 1)):
    bad = deepcopy(matched[0])
    bad["info"][k] = v
    reject(verify_watch, bad)
for path, field, value in ((["target_watch"], "last", 1), (["owner_watch", 1], "first", 1),
                           (["exchanges", 0], 1, -1), (["call_cpu"], 0, 0),
                           (["arrays"], "socket_owner", 4), ([], "requests_sha256", "abc")):
    bad = deepcopy(matched[2])
    target = bad
    for part in path:
        target = target[part]
    target[field] = value
    reject(verify_watch, bad)
bad = deepcopy(matched[0])
bad["exchanges"] = []
reject(verify_watch, bad)
