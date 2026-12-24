# SPDX-License-Identifier: BUSL-1.1
"""Count earlier completions directly and check the aggregate backlog bounds."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import arrival_depth as a
from pipeline_report import ARCHIVE, read
from cycle_ledger import requests
from dispatch_report import percentile


class Depth(unittest.TestCase):
    def test_original(self):
        row = json.loads(a.ORIGINAL.read_text())
        p99,p999,p9999 = a.limits(row)
        self.assertEqual(p99["ahead"],[36,38])
        self.assertEqual(p99["4"],[40935920,43501455])
        self.assertEqual(p99["16"],[25935920,28501455])
        self.assertEqual(p999["ahead"],[60,62])
        self.assertEqual(p9999["ahead"],[80,81])
        with redirect_stdout(StringIO()) as table:
            a.report(row)
        self.assertIn(table.getvalue().strip(),(ROOT/"docs/remote-ssd.md").read_text())
        for path,key in (("plan","clients"),("plan","rate"),("plan","mixed_records"),
                         ("LOAD","completed"),("DISPATCH","blocked_ns")):
            changed = deepcopy(row)
            changed[path][key] += 1
            with self.assertRaises(ValueError):
                a.limits(changed)
        for drain in (935919,935920):
            row["LOAD"]["drain_ns"] = drain
            bound = a.limits(row)[0]
            self.assertEqual(bound["36"][0] > 0,drain < 935920)
            self.assertEqual(bound["ahead"][0] >= 36,drain < 935920)

    def test_rotations(self):
        slots = list(requests(20,4000))
        for k in (1,4,14,17,31,32,33,51,53,68,69):
            gaps = []
            for lane in range(20):
                reads = [i for i,(_,put) in enumerate(slots[lane::20]) if not put]
                gaps.extend(y-x for x,y in zip(reads,reads[k:]))
            self.assertEqual(a.span(k),(min(gaps),max(gaps)))
        for k,minimum in ((14,2),(31,5)):
            for lane in range(20):
                reads = [i for i,(_,put) in enumerate(slots[lane::20]) if not put]
                for x,y in zip(reads,reads[k:]):
                    self.assertGreaterEqual(y-x-k,minimum)

    def test_direct(self):
        # Explicit lists of pending requests include simultaneous replies,
        # ties at the next due time, and long stalls in the last rotation.
        rng = random.Random(2871)
        for tick in (1250000,2500000,5000000):
            for pause in (0,1,8,41,120):
                finishes,counts = [],[]
                waits = {str(k):[] for k in a.DEPTHS}
                for j,(_,put) in enumerate(requests(20,3200)):
                    due = j*(tick//20)
                    prior = finishes[j%20::20]
                    end = max(due+rng.choice((0,tick,tick//5)),prior[-1] if prior else 0)
                    if j//20 in (3,91,159) and j%20 < 6:
                        end = max(end,due+pause*tick)
                    finishes.append(end)
                    if not put:
                        counts.append(sum(t > due for t in prior))
                        for d in a.DEPTHS:
                            waits[str(d)].append(max(0,prior[-d]-due) if len(prior) >= d else 0)
                direct = a.measure(finishes,tick)
                elapsed = sorted(finishes[j]-j*(tick//20) for j,(_,put) in
                                 enumerate(requests(20,len(finishes))) if not put)
                drain = max(0,max(finishes)-160*tick)
                for rank,x in zip(a.RANKS,direct,strict=True):
                    pos = len(elapsed)-len(elapsed)//rank-1
                    self.assertEqual(x["ahead"],sorted(counts)[pos])
                    self.assertEqual(x["elapsed"],elapsed[pos])
                    for key,values in waits.items():
                        self.assertEqual(x[key],sorted(values)[pos])
                    caps = a.bounds(percentile(elapsed,10000-10000//rank),drain,tick)
                    for key,(lo,hi) in caps.items():
                        self.assertTrue(lo <= x[key] <= hi)
        finishes[20] = finishes[0]-1
        with self.assertRaises(ValueError):
            a.measure(finishes,tick)

    def test_traces(self):
        records = read(ARCHIVE/"arrival.jsonl")
        trials = [row for name in ("linux","macos","lower") for row in read(ARCHIVE/(name+".jsonl"))]
        self.assertEqual(len(records),32)
        with redirect_stdout(StringIO()) as table:
            a.comparison(trials,records)
        for part in table.getvalue().strip().split("\n\n"):
            self.assertIn(part,(ROOT/"docs/pipeline.md").read_text())
        with self.assertRaises(ValueError):
            a.comparison(trials,records[::-1])
        for r,record in zip(trials,records,strict=True):
            free = record["free_late"].copy()
            free["combined"] += 1
            with self.assertRaises(ValueError):
                a.validate_free(r,free)
            for key in ("ahead","4","elapsed"):
                bad = deepcopy(record["measured"])
                bad[0][key] = a.limits(r)[0][key][1]+1 if key != "elapsed" else r["GET"]["p99_ns"]+1
                with self.assertRaises(ValueError):
                    a.validate(r,bad)


if __name__ == "__main__":
    unittest.main()
