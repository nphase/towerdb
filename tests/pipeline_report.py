# SPDX-License-Identifier: BUSL-1.1
"""Check pipeline occupancy, ordered delivery and all published trial tables."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import pipeline_report as p


class Pipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.linux,cls.host,cls.restarts,cls.lower = (p.read(p.ARCHIVE/name) for name in
                                                   ("linux.jsonl","macos.jsonl","restarts.jsonl","lower.jsonl"))

    def test_split(self):
        self.assertEqual(p.split(10,20,23,40,55),(10,3,17,15))
        self.assertEqual(p.split(10,8,19,12,26),(0,9,0,7))
        self.assertEqual(p.split(10,0,10,20,20),(0,0,10,0))
        for times in ((10,15,14,20,25),(10,5,8,12,30),(10,11,15,18,17),(10,14,15,13,18)):
            with self.assertRaises(ValueError):
                p.split(*times)

    def test_archive(self):
        p.verify_all(self.linux,self.host,self.restarts,self.lower)
        rows = self.linux+self.host+self.lower
        self.assertEqual(sum(r["LOAD"]["completed"] for r in rows),5184000)
        self.assertEqual(sum(r["SET"]["samples"] for r in rows),777600)
        self.assertEqual(sum(r["checked"] for r in rows),250240)
        for d in (1,4,16):
            for a,b in p.matched(self.linux,d):
                self.assertEqual((a%2,a//8),(b%2,b//8))
            for a,b in p.matched(self.host,d):
                self.assertEqual(a//4,b//4)
        out = StringIO()
        with redirect_stdout(out):
            p.report(self.linux,self.host,self.restarts,self.lower)
        doc = (ROOT/"docs/pipeline.md").read_text()
        for table in out.getvalue().strip().split("\n\n"):
            self.assertIn(table,doc)

    def test_deadlines(self):
        self.assertEqual((p.TARGET,p.ORIGINAL),(250000,47185920))
        self.assertTrue(all(r["GET"]["p99_ns"] >= p.TARGET
                            for r in self.linux+self.host+self.lower))
        pairs = p.matched(self.linux,4)
        for indices,counts in (([a for a,b in pairs],(38640,3030)),
                               ([b for a,b in pairs],(69705,9790))):
            elapsed = [self.linux[i]["timing"]["GET"]["elapsed"] for i in indices]
            self.assertEqual(tuple(sum(t[k] for t in elapsed) for k in ("late","extreme")),counts)
        linux = [self.linux[a] for a,b in pairs]
        slow = [r for r in self.lower if r["plan"]["rate"] == 4000]
        for rows,counts in ((linux,(633701,20232)),(slow,(137419,137419))):
            self.assertEqual(tuple(sum(r["timing"]["free"][k] for r in rows)
                                   for k in ("n","late")),counts)

    def test_damage(self):
        for path in (("timing","peak"),("PIPELINE","overlapped"),("timing","GET","rtt","total_ns"),
                     ("timing","deadline","extreme","earlier"),("DISPATCH","blocked_ns"),
                     ("plan","pipeline_depth"),("checked",),("schedule_ns",),("CAPACITY","refused")):
            rows = deepcopy(self.host)
            m = rows[3]
            for key in path[:-1]:
                m = m[key]
            m[path[-1]] += 1
            with self.assertRaises(ValueError):
                p.verify(rows,True)
        for key,v in (("refused",1),("reopened_seastar",True),("checked",119),
                      ("ledger","0"*64),("overlapped",0)):
            rows = deepcopy(self.restarts)
            rows[-1][key] = v
            with self.assertRaises(ValueError):
                p.verify_restarts(rows)
        rows = deepcopy(self.lower)
        rows[0]["plan"]["rate"] = 16000
        with self.assertRaises(ValueError):
            p.verify(rows,True,True)


if __name__ == "__main__":
    unittest.main()
