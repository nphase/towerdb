# SPDX-License-Identifier: BUSL-1.1
"""Check queue reconstruction, clipped overlap and the SSD service-time replays."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import write_bursts as wb


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid probe accepted")


def brute(work, period, target):
    # Simulate every starting point independently, with an empty queue.
    answers = []
    for first in range(len(work)):
        elapsed = 0
        for i in range(first, len(work)):
            elapsed = max(0, elapsed-period)+work[i]
            if elapsed >= target:
                answers.append((i-first+1, first))
                break
    return min(answers, default=None)


rng = random.Random(431)
for _ in range(1000):
    costs = [rng.randrange(1, 200) for _ in range(rng.randrange(1, 30))]
    target = rng.randrange(101, 800)
    assert wb.shortest(costs, 100, target) == brute(costs, 100, target)
assert wb.shortest([6, 6, 1, 6, 6], 5, 7) == (2, 0)
assert wb.shortest([1, 7, 7], 5, 7) == (1, 1)
assert wb.shortest([6, 1, 6], 5, 7) is None
reject(wb.shortest, [1, 0], 5, 7)
reject(wb.permutation, 31, 10, 0)
for width in wb.WIDTHS:
    order = wb.permutation(1000, width, 3)
    assert sorted(order) == list(range(1000))
    assert all(v % width == i % width for i, v in enumerate(order))

w = dict(owner=0, costs=[[4, 1, 4, 1, 0]],
         writes=[[[0, 4, 10], [5, 9, 10]], [[0, 8, 1]], [[2, 5, 1], [5, 8, 50000]], [[1, 10, 20]]])
assert wb.simultaneous(w) == (10, 5, 2)
w["writes"][2][1][0] = 4
reject(wb.simultaneous, w)

sources = list(map(json.loads, wb.SOURCE.read_text().splitlines()))
rows = list(map(json.loads, (wb.SOURCE.parent/"gce-write-bursts.jsonl").read_text().splitlines()))
wb.probe.verify(sources)
with redirect_stdout(StringIO()):
    wb.report(rows, sources)
    reject(wb.report, rows[:-1], sources)
assert [len(r["witness"]["costs"]) for r in rows if r["witness"]] == [79, 43, 28, 6, 22, 11, 44]
for i in (3, 12):
    span, overlap, frequent = wb.simultaneous(rows[i]["witness"])
    assert overlap == frequent and 100*overlap > 98*span
    assert max(r["p99"] for r in rows[i]["shuffled"]["1"]) < 3_500_000
bad = deepcopy(rows[12])
bad["witness"]["costs"][0][0] = 0
reject(wb.verify, bad, sources[12])
bad = deepcopy(rows[3])
bad["witness"]["writes"][bad["witness"]["owner"]].pop()
reject(wb.verify, bad, sources[3])
reject(wb.verify, rows[1], sources[0])
