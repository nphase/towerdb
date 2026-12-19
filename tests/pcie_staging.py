# SPDX-License-Identifier: BUSL-1.1
"""Sparse deadline evidence from the original PCIe capture and timing bounds."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import pcie_staging as p


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid evidence accepted")


assert p.crc32c(b"123456789") == 0xe3069283
assert p.difference(10, 10, 0) == -1_000_000
assert p.difference(7, 62, 5) == -58_947_369
assert p.difference(62, 7, 5) == 51_428_571
assert p.max_gap({1: 200, 4: 201, 5: 160}, 5) == (40, 43_157_895)
reject(p.precedence, [0, 20], [[20, 0]])
assert p.waiting({0: 4_000_000}) == {20: 2_750_000, 40: 1_500_000, 60: 250_000}
overlap = p.waiting({0: 11_000_000, 140: 11_250_000})
assert 140 not in overlap and overlap[160] == 1_250_000 and 180 not in overlap
assert not p.waiting({0: 1_250_000})
assert not p.waiting({p.END-20: p.END*p.NS+1})

# Simulate distinct offsets, changing rates at the limits of the allowance,
# truncation, overtaking and a scheduled burst. A lower bound may never
# charge more than the true time before that earlier stage.
rng = random.Random(101)
slots = [i for i in range(16000) if p.is_set(i)]
actual = {}
thread = [0]*20
for i in slots:
    cost = rng.randrange(1, 200_000) + (53_000_000 if 4999 < i < 5020 else 0)
    actual[i] = max(i*p.NS, thread[i%20])+cost
    thread[i%20] = actual[i]+1000
sequences = [[] for _ in range(4)]
for i in sorted(slots, key=actual.get):
    sequences[rng.randrange(4)].append(i)
edges = p.precedence(slots, sequences)
observed = p.waiting(actual)
for error in (0, 1, 5):
    wall, previous = rng.randrange(10**16, 10**17), 0
    markers = {}
    for i in sorted(slots, key=actual.get):
        wall += (actual[i]-previous)*(100+rng.choice((-error, error)))
        previous = actual[i]
        if p.expires(i+1):
            markers[i] = wall//100_000_000
    for use in (None, error):
        plain = p.earliest(slots, markers, use)
        ordered = p.earliest(slots, markers, use, edges)
        assert all(i*p.NS <= plain[i] <= ordered[i] <= actual[i] for i in slots)
        assert all(n <= observed[slot] for slot, n in p.waiting(ordered).items())


row = json.loads(p.SOURCE.read_text())
data = json.loads((repo/"docs/results/gce-pcie-staging.json").read_text())
assert len(data["records"]) == 5894
assert sum(bool(r[2]) for r in data["records"]) == 1394
with redirect_stdout(StringIO()) as table:
    p.report(row, data)
assert table.getvalue().strip() in (repo/"docs/ssd-staging.md").read_text()
assert "60.053 | 4 | 1,074 | 23 | 18.974" in table.getvalue()
assert "62.220 | 22 | 4,112 | 58 | 79.199" in table.getvalue()
for index in range(4):
    bad = deepcopy(data)
    bad["records"][0][index] += 1 if index != 1 else p.SLICE
    reject(p.validate, row, bad)
bad = deepcopy(data)
bad["heads"][0][0] += 1
reject(p.validate, row, bad)
reject(p.validate, row, dict(data, region_sha256="wrong"))
reject(p.validate, row, dict(data, records=data["records"][:-1]))
bad = deepcopy(data)
del bad["records"][next(i for i, record in enumerate(bad["records"]) if not record[2])]
reject(p.validate, row, bad)
