# SPDX-License-Identifier: BUSL-1.1
"""Envelope and replay checks for priority before cleaning."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import versioned_priority as p


def rejects(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("bad priority evidence accepted")


# Adjacent slices cannot be coalesced. A later slice may start exactly
# as an earlier one ends. A tie with the arrival stays in the second group.
intervals = ([2,9,12,20],[9,11,15,32])
assert p.split_slices(intervals,6,14)==(3,4)
assert p.split_slices(intervals,9,11)==(0,2)
assert p.split_slices(intervals,15,20)==(0,0)
assert p.split_slices(intervals,21,21)==(0,0)
rejects(p.split_slices,intervals,4,2)
rng = random.Random(356)
for _ in range(600):
    start,stop = sorted((rng.randrange(37),rng.randrange(37)))
    expected = [0,0]
    for t in range(start,stop):
        for a,b in zip(*intervals):
            if a<=t<b:
                expected[a>=start] += 1
    assert p.split_slices(intervals,start,stop) == tuple(expected)

with redirect_stdout(StringIO()) as out:
    p.report()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/versioned-priority.md").read_text()
assert len(tables)==5 and all(t in doc for t in tables)
folder = p.ARCHIVE/"protect-priority-3"
row = p.read(folder)
data = json.loads((folder/"timing").read_text())
rejects(p.resources,row,False,True)
rejects(p.resources,row,True,False)
for key in ("scale_reclaim","nvme_shard_pages","yield_reclaim"):
    changed = deepcopy(row)
    changed["space"][key] += 1
    rejects(p.resources,changed,True,True)
for key in ("min_free_pages","reclaim_yields"):
    changed = deepcopy(row)
    changed["cleaning"][1][key] = 1000000000
    rejects(p.resources,changed,True,True)
for key in ("any","late","both","started","later","following","blocked","behind_started",
            "behind_later","prior_late","started_replay","later_long"):
    changed = deepcopy(data)
    changed["queue"]["priority"][0][key] = 10**15
    rejects(p.verify_priority,changed,row)
