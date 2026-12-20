# SPDX-License-Identifier: BUSL-1.1
"""Validate shutdown rows and the isolated SPDK write-delay fixtures."""
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"tools"))
from write_progress import burst_bounds, summarize

base = "PROGRESS 0 1 4 100 0 3 1 3 1 1 0 0 0 10400000 400000 W 10 40000 10450000 100"
data = "WRITE_PROGRESS 0 1 B 1 0 0 0 0 0 0 0"
desc = "WRITE_PROGRESS 0 1 D 2 2 1 150000 10300000 400000 10 100000"
next_tick = "PROGRESS 0 2 1 5 0 1 0 1 0 1 0 0 0 20000010 12000000 W 5 3000000 20000020 20"
straddle = "WRITE_PROGRESS 0 2 D 1 1 0 11750000 20000010 12000000 5 3000000"

s, = summarize([base, data, desc, next_tick, straddle], 1)
assert s["data"] == dict(count=1, late=0, frequent=0, excess_ns=0, first=None)
assert s["descriptor"] == dict(count=3, late=3, frequent=1, excess_ns=11900000,
                                first=dict(start_ns=8000010, end_ns=20000010, gap_ns=3000000, checks=5))


def reject(lines):
    try:
        summarize(lines, 1)
    except ValueError:
        return
    raise AssertionError("invalid write log accepted")


for lines in ([base], [base, data, data, desc], [base, desc], [desc], [base, data, desc+" extra"],
              [base, data.replace(" 0 0 0 0 0", " 1 0 0 0 0"), desc]):
    reject(lines)
for i, bad in enumerate(("1", "3", "Z", "3", "3", "2", "149999", "20000000", "249999", "0", "400001"), 1):
    changed = desc.split()
    changed[i] = bad
    reject([base, data, " ".join(changed)])

# The first descriptor completed after a later submission, crossing
# multiple buckets. Its read count and silence must come from its own row.
reads = "DESCRIPTOR_READS 0 1 1 2 1 2 150000"
silent = "DESCRIPTOR_READS 0 2 0 0 0 0 12000000"
lines = [base, data, desc, reads, next_tick, straddle, silent]
s, = summarize(lines, 1, require_reads=True)
assert s["descriptor"] == dict(count=3, late=3, frequent=1, excess_ns=11900000,
                                with_reads=1, completions=2, dense=1,
                                first=dict(start_ns=8000010, end_ns=20000010, gap_ns=3000000,
                                           checks=5, reads=0, silence_ns=12000000))
s, = summarize(lines, 1, require_reads=True, burst_ms=10)
assert s["descriptor"]["burst"] == dict(ms=10, lower=dict(ns=12000000, late=1, end_tick=2),
                                        upper=dict(ns=12650000, late=3, end_tick=2))
empty = dict(ns=0, late=0, end_tick=None)
assert burst_bounds([], 240) == dict(ms=240, lower=empty, upper=empty)
sparse = [(3, 1, 500000), (500, 2, 700000), (524, 1, 600000)]
assert burst_bounds(sparse, 240) == dict(ms=240, lower=dict(ns=700000, late=2, end_tick=500),
                                         upper=dict(ns=1300000, late=3, end_tick=524))
for invalid in (0, -10, 11, 1.5):
    try:
        summarize(lines, 1, burst_ms=invalid)
    except ValueError:
        continue
    raise AssertionError("invalid rolling window accepted")
reject(lines[:-1])
reject([*lines, reads])
try:
    summarize([base, data, desc], 1, require_reads=True)
except ValueError:
    pass
else:
    raise AssertionError("accepted missing descriptor read counts")
for i, bad in enumerate(("1", "3", "0", "1", "2", "3", "110000"), 1):
    changed = reads.split()
    changed[i] = bad
    reject([base, data, desc, " ".join(changed)])

rows = list(map(json.loads, (repo/"docs/results/docker-write-progress.jsonl").read_text().splitlines()))
assert [r["case"] for r in rows] == ["writes-"+v for v in (
    "native-0", "native-2000", "seastar-2000", "seastar-0", "four-0", "four-2000")]
for row in rows:
    n = 4 if "four" in row["case"] else 1
    assert len(row["owners"]) == n and row["checked"] == 16*n and row["device_writes"] == 64*n
    for owner in row["owners"]:
        assert set(owner) == {"data", "descriptor"}
        for r in owner.values():
            assert 0 <= r["frequent"] <= r["late"] <= r["count"] == 32
            assert not row["case"].endswith("-2000") or r["late"] == 32
            if r["late"]:
                assert 250000 <= r["first_ns"] <= (r["checks"]+1)*r["gap_ns"]
                assert r["gap_ns"] <= r["first_ns"] and r["first_ns"]-250000 <= r["excess_ns"]
            else:
                assert not r["excess_ns"] and "first_ns" not in r

assert sum(r["checked"] for r in rows) == 192
assert sum(r["device_writes"] for r in rows) == 768
assert sum(o["data"]["late"] for r in rows for o in r["owners"]) == 195
assert sum(o["descriptor"]["late"] for r in rows for o in r["owners"]) == 192
