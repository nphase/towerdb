# SPDX-License-Identifier: BUSL-1.1
"""Check all signed GET contrasts against independently generated and recorded replies."""
from copy import deepcopy
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import pcie_waves as waves
from pcie_waves import p


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("inconsistent evidence accepted")


# Verify the signed inequalities with truncated clocks at both rate limits.
# Each SET follows a verified GET and has its own reply before the next GET.
rng = random.Random(147827)
for error in (0, 1, 5, 10, 20):
    for _ in range(250):
        s = 1600
        markers, elapsed, waits = {}, [], []
        t, wall = 0, rng.randrange(100_000_000)
        for j in range(4):
            i = s+1600*j
            staged = i*p.NS+rng.randrange(75_000_000)
            wall += (staged-t)*(100+rng.choice((-error, 0, error)))
            markers[i] = wall//100_000_000
            t = staged
            if j%2:
                ack = staged+rng.randrange(6_000_000)
                waits.append(max(0, ack-(i+20)*p.NS))
                elapsed.append(waits[-1]+rng.randrange(6_000_000))
            else:
                reply = rng.randint((i-20)*p.NS, staged)
                elapsed.append(reply-(i-20)*p.NS)
                waits.append(rng.randint(0, elapsed[-1]))
        get, bounds = waves.swings(s, markers, error)
        assert get == [1580, 3220, 4780, 6420]
        for (high, low), bound in zip(((1, 0), (1, 2), (3, 2)), bounds, strict=True):
            assert bound <= waits[high]-elapsed[low]
            assert bound <= min(x[high]-x[low] for x in (elapsed, waits))

# A flat schedule and its exact verified client timings must never show a swing.
end = 2*p.RATE
samples, client = {}, {}
for i in range(end):
    due = i*p.NS
    if p.is_set(i) and p.expires(i+1):
        samples[i] = (due, due, due//1_000_000)
    client[i] = (due, due+500)
flat = waves.compare(0, end, samples, client)
assert flat["triples"] == 252 and not flat["predicted"] and not flat["observed"]
wrong = dict(samples)
wrong[3200] = (0, 0, samples[3200][2]+40)
reject(waves.compare, 0, end, wrong, client)

row = json.loads(p.SOURCE.read_text())
marks = waves.original(row, json.loads(p.SOURCE.with_name("gce-pcie-staging.json").read_text()))
rows = waves.group(marks, waves.FIRST, 5)
assert waves.tally(rows) == (13, 12, 9, 8)
assert rows[19] == (922579, [922559, 924199, 925759, 927399], (25119047, 32236842, 51785714))
affected = [s for _, (s, _, limits) in rows.items() if min(limits) >= 20_000_000]
assert sorted(i%20 for i in affected) == [2, 4, 6, 11, 12, 15, 18, 19]
for leg in (1, 3):
    assert {p.record_owner(i + waves.STRIDE*leg) for i in affected} == set(range(4))
ordered = [s for s, _, limits in rows.values() if min(limits) > 0]
assert min(marks[s+3200] for s in ordered)-max(marks[s+1600] for s in ordered) == 4
assert row["windows"][57]["max_ns"] == 67760483
for threshold, gap in ((1, 51677017), (20_000_000, 91302017)):
    selected = [get for _, get, values in rows.values() if min(values) >= threshold]
    last = max(x[1] for x in selected)
    first = min(x[3] for x in selected)
    assert last == 924199 and first == (926110 if threshold == 1 else 926744)
    assert (first-last)*p.NS-row["windows"][57]["max_ns"] == gap
starts = range(p.BEGIN+320, p.END-6400+1, 320)
counts = [waves.tally(waves.group(marks, s, 5))[0] for s in starts]
assert len(counts) == 80 and sum(n > 0 for n in counts) == 9 and max(counts) == 13
assert "\n".join(waves.report(marks)) in (repo/"docs/ssd-waves.md").read_text()
reject(waves.group, {i:t for i,t in marks.items() if i != 922579}, waves.FIRST, 5)
reject(waves.swings, 922579, marks, 100)
reject(waves.swings, 922579, {**marks, 924179: 0}, 5)

controls = list(map(json.loads, p.SOURCE.with_name("docker-pcie-waves.jsonl").read_text().splitlines()))
waves.verify(controls)
assert [sum(r[k] for r in controls) for k in ("triples", "predicted", "observed")] == [3024, 2, 8]
assert min(r["slack_ns"] for r in controls) == 1783485
for field, value in (("triples", 251), ("begin", -1), ("predicted", 253), ("client", "wrong"),
                     ("observed", -1), ("slack_ns", -1), ("slot", 0), ("server", "wrong")):
    invalid = deepcopy(controls)
    invalid[0][field] = value
    reject(waves.verify, invalid)
