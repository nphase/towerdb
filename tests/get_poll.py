# SPDX-License-Identifier: BUSL-1.1
"""Check matched workload, restart evidence and the published completion-poll tables."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from itertools import product
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import get_poll_report as gp
import earlier_replies as earlier


class GetPoll(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = gp.read(gp.ARCHIVE/"runs.jsonl")
        cls.runtime = gp.read(gp.ARCHIVE/"runtime.jsonl")

    def test_results(self):
        gp.verify(self.rows)
        gp.verify_runtime(self.runtime)
        self.assertEqual(sum(r["LOAD"]["completed"] for r in self.rows),3072000)
        self.assertEqual(sum(r["SET"]["samples"] for r in self.rows),460800)
        self.assertEqual(sum(r["checked"] for r in self.rows),125120)
        self.assertEqual(sum(r["checked"] for r in self.runtime),480)
        self.assertEqual(sum(r["gets"] for r in self.runtime),27200)
        self.assertEqual(sum(r["sets"] for r in self.runtime),4800)
        traced = [r["rx"] for r in self.rows if "rx" in r]
        self.assertEqual(sum(v["status"]["ok"] for v in traced),1536000)
        self.assertEqual(sum(v["blocking"]["n"] for v in traced),123783)
        self.assertEqual(sum(v["first"]["extreme"]["prior"] for v in traced),123223)
        self.assertEqual(sum(v["earlier"]["extreme"]["1"] for v in traced),99971)
        self.assertEqual(sum(v["earlier"]["extreme"]["all"] for v in traced),236)
        self.assertEqual(sum(v["earlier"]["late"]["all"] for v in traced),154585)
        self.assertEqual(sum(gp.COUNT-r["LOAD"]["in_window"] for r in self.rows),78)
        enabled = [gp.totals(r) for r in self.rows if r["info"]["poll_gets_before_service"]]
        self.assertEqual(tuple(map(sum,zip(*enabled,strict=True))),(1247169,7955965,729233,761560))
        self.assertEqual(sum(self.rows[a]["GET"]["p99_ns"] > self.rows[b]["GET"]["p99_ns"]
                             for a,b in gp.pairs(self.rows)),3)
        self.assertEqual(list(gp.pairs(self.rows)),[(0,2),(3,1),(6,4),(5,7),(10,8),(9,11),(12,14),(15,13)])
        out = StringIO()
        with redirect_stdout(out):
            gp.report(self.rows,self.runtime)
        doc = (ROOT/"docs/get-poll.md").read_text()
        for table in out.getvalue().strip().split("\n\n"):
            self.assertIn(table,doc)

    def test_earlier_exchanges(self):
        # Exhaust every deletion pattern on each of two short connections.
        # Include an idle reset, a slow GET inside a backlog, and equality.
        costs = [[21,3,17,5,1,1,1,23,1], [1,1,1,1,2,20,10,5,6]]
        limits = {"late":10,"extreme":18}
        expected = {level:dict.fromkeys(earlier.LABELS,0) for level in limits}
        commands = []
        last = [0,0]
        for j in range(2*len(costs[0])):
            i,lane = divmod(j,2)
            put = i in (0,4,7)
            start = max(5*j,last[lane])
            last[lane] = start+costs[lane][i]
            commands.append((put,start+1,last[lane],0,0))
            if put:
                continue
            best = {k:last[lane] for k in earlier.LABELS}
            for removed in product((0,1),repeat=i):
                finish = 0
                for pos,skip in enumerate(removed):
                    finish = max(finish,10*pos+5*lane)+(0 if skip else costs[lane][pos])
                score = max(finish,5*j)+costs[lane][i]
                for k in best:
                    if k == "all" or sum(removed) <= int(k):
                        best[k] = min(best[k],score)
            for level,threshold in limits.items():
                for k,v in best.items():
                    expected[level][k] += v-5*j >= threshold
        result = earlier.remaining(commands,2,5,limits)
        self.assertEqual(result,expected)
        # A single busy episode longer than the largest budget.
        commands = [(False,20*i,20*(i+1),0,0) for i in range(50)]
        result = earlier.remaining(commands,1,10,{"late":30})
        self.assertEqual(result["late"]["16"],17)
        self.assertEqual(result["late"]["all"],0)

    def test_mismatch(self):
        for i,path,value in [
                (0, ("checked",), 7819),
                (0, ("info","reactor_0_extra_get_polls"), 1),
                (1, ("info","poll_gets_before_service"), 0),
                (1, ("info","reactor_1_extra_get_polls"), 0),
                (1, ("info","reactor_2_useful_get_polls"), 0),
                (1, ("info","reactor_3_extra_get_completions"), 200000),
                (2, ("info","reactor_2_async_gets"), 40000),
                (2, ("rx","service","GET","io","n"), 0),
                (2, ("rx","earlier","extreme","2"), 99999),
                (2, ("rx","service","SET","admission","total_ns"), 0),
                (8, ("info","reactor_2_async_gets"), 0),
                (9, ("info","poll_gets_before_service"), 1)]:
            rows = deepcopy(self.rows)
            entry = rows[i]
            for key in path[:-1]:
                entry = entry[key]
            entry[path[-1]] = value
            with self.assertRaises(ValueError):
                gp.verify(rows)
        rows = self.rows[:]
        rows[0],rows[2] = rows[2],rows[0]
        with self.assertRaises(ValueError):
            gp.verify(rows)

    def test_restart(self):
        for key,value in (("reopened_seastar",True),("checked",119),("refused",1),
                          ("extra_get_completions",0),("poll_gets_before_service",0)):
            rows = deepcopy(self.runtime)
            rows[3][key] = value
            with self.assertRaises(ValueError):
                gp.verify_runtime(rows)


if __name__ == "__main__":
    unittest.main()
