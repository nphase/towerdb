# SPDX-License-Identifier: BUSL-1.1
"""Validate the archived placement and exhaustively check small waiting bounds."""
from copy import deepcopy
from itertools import combinations
import json
import random
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import pcie_routes as routes


def rejects(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("inconsistent server counters accepted")


# Cross-check the assignment bound by enumerating every possible location of
# the tail on short serial lanes. Include empty targets and run boundaries.
rng = random.Random(58000)
for _ in range(125):
    lanes = [(sorted(rng.sample(range(8), rng.randint(1, 5))),
              sorted(rng.sample(range(8), rng.randint(0, 7)))) for lane in range(2)]
    sources = [(lane, s) for lane, (ids, _) in enumerate(lanes) for s in ids]
    size = rng.randint(1, len(sources))
    distance = rng.randint(1, 7)
    minimum, limit, unused = routes.guaranteed(lanes, distance, size)
    if minimum:
        assert limit > 0 and minimum == (size-unused+limit-1)//limit
    for slow in combinations(sources, size):
        forced = {(lane, j) for lane, s in slow for j in lanes[lane][1] if 0 < j-s <= distance}
        assert minimum <= len(forced)
assert routes.guaranteed([([1, 3], [1, 3])], 1, 2)[0] == 0
assert routes.guaranteed([([0, 1, 2], [3])], 3, 3)[0] == 1

row = json.loads(routes.p.SOURCE.read_text())
markers = json.loads(routes.p.SOURCE.with_name("gce-pcie-staging.json").read_text())
route_doc = (root/"docs/ssd-routes.md").read_text()
assert "\n".join(routes.tables(row, markers)) in route_doc
bad = deepcopy(row)
bad["info"]["owners"][0]["forwarded"] += 1
bad["info"]["owners"][1]["forwarded"] -= 1
rejects(lambda: routes.replay(bad))
bad = deepcopy(row)
bad["info"]["rotate_accept"] = 0
rejects(lambda: routes.replay(bad))
bad = deepcopy(row)
bad["info"]["owners"][2]["accepted"] -= 1
rejects(lambda: routes.replay(bad))

# Check the specific 5% expiry witnesses in the original window without
# using physical append order. The first timed connection starts at owner 3.
p = routes.p
times = {i: ttl-100 for i, _, ttl, _ in markers["records"] if ttl and p.BEGIN <= i < p.END}
waits = p.waiting(p.earliest(times, times, 5))
local_tail = sorted(i for i, ns in waits.items() if ns >= 47_185_920 and p.record_owner(i) == (3+i)%4)
assert local_tail == [923220, 923247, 923558, 923578, 923598]
assert waits[923247] == 56509868 and p.record_owner(923207) == 1 and p.record_owner(923247) == 2
