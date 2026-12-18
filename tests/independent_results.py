# SPDX-License-Identifier: BUSL-1.1
"""Check bounded queue lookahead, verified restarts and the sampled TTL discrepancy."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from clock_bounds import expiry_windows
from independent_gets import inspect, report, window

results = repo/"docs/results"
delay = (results/"docker-independent-gets-delay.txt").read_text().splitlines()
assert len(delay) == 10
for n in (1, 2):
    block = delay[5*(n-1):5*n]
    assert block[-1] == f"RECOVERED {n} 5"
    for j, line in enumerate(block[:-1]):
        tag, owners, engine, policy, elapsed, checks = line.split()
        assert tag == "ORDER" and int(owners) == n
        assert engine == ("seastar" if n == 1 and j >= 2 else "native")
        assert policy == ("independent" if j in (1, 2) else "queued")
        if policy == "independent":
            assert 120_000_000 <= int(elapsed) < 200_000_000 and 1 <= int(checks) <= 2
        else:
            assert int(elapsed) >= 450_000_000 and int(checks) == 0


def reject(fn, data):
    try:
        with redirect_stdout(StringIO()):
            fn(data)
    except ValueError:
        return
    raise AssertionError("altered results accepted")


rows = [json.loads(line) for line in (results/"docker-independent-gets.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo/"docs/independent-gets.md").read_text()
assert sum(o.get("ring_independent_gets", 0) for r in rows for o in r["info"]["owners"]) == 32
reject(report, rows[::-1])
reject(report, rows[:2])
for key, wrong in (("ring_independent_gets", 999999), ("ring_independent_checks", 10000000),
                   ("ring_before_clean_gets", -1), ("ring_queued_commit_gets", -1)):
    bad = deepcopy(rows[1])
    bad["info"]["owners"][0][key] = wrong
    reject(inspect, bad)
for key, wrong in (("independent_gets", 0), ("mtls_pending_limit", 512), ("async_mget", 1)):
    bad = deepcopy(rows[1])
    bad["info"][key] = wrong
    reject(inspect, bad)

# Integer wall time exactly 100 ms apart with a conservative steady bracket
# of 98,999,999 ns qualifies. The client treats 99 ms as uncertain.
start = [1000, 1000999999, 1002]
end = [99000995, 1100000000, 99000999]
assert expiry_windows([start, end])["pairs"] == 1
assert not expiry_windows([start, [*end[:2], end[2]+1]])["pairs"]
assert not expiry_windows([start, [end[0], end[1]-1, end[2]]])["pairs"]
assert window(rows[0]) == (96103916, 99557111, 100)
bad = deepcopy(rows[0])
bad["expiry_windows"]["shortest"][1][2] -= 1_000_000
reject(window, bad)
for r in rows:
    times = window(r)
    if times is None:
        continue
    span, wall, delta = times
    phase = r["expiry_windows"]["shortest"][0][2] % 1_000_000
    output = subprocess.check_output([sys.argv[1], "sample", str(phase), str(span), str(wall)],
                                     timeout=15, text=True)
    lines = output.splitlines()
    assert len(lines) == 2
    for adjusted, line in enumerate(lines):
        fields = {k: int(v) for k, v in (pair.split("=") for pair in line.split())}
        assert fields == dict(adjusted=adjusted, key=3351, version=865932, steady_ns=span,
                              elapsed_ms=delta if adjusted else (phase+span)//1_000_000,
                              nil=adjusted, flagged=adjusted, recovered_bytes=8192)
