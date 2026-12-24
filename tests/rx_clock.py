# SPDX-License-Identifier: BUSL-1.1
"""Exercise clock steps, partial records, stage boundaries and the Linux archive."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import rx_report as rx


class ReceiveClock(unittest.TestCase):
    def setUp(self):
        self.c = [0, 2000, 0, 0, 0, 3000]
        self.s = [0]*30
        self.s[1:5] = (8000, 10000, 1, 11000)
        self.s[7] = 1
        self.s[23:] = (10500, 10600, 1010610, 10620, 1005000, 100, 100)
        self.x = [0]*12
        self.x[5], self.x[11] = 12000,14000

    def test_clock_step(self):
        a,b = self.s,self.s.copy()
        b[25] += 15
        self.assertEqual(rx.calibrate([a,b]),(1000005,1000010))
        b[25] += 6
        with self.assertRaises(ValueError):
            rx.calibrate([a,b])
        a[24] = a[23]-1
        with self.assertRaises(ValueError):
            rx.calibrate([a])

    def test_record(self):
        offsets = rx.calibrate([self.s])
        def result():
            return rx.interval(self.c,self.s,offsets)
        self.assertEqual(result(), ("ok",(3990,6010)))
        for index, value, kind in [(3,0,"partial"),(7,2,"partial"),(28,99,"partial"),
                                   (29,101,"partial"),(27,0,"missing"),(27,2000000,"order")]:
            saved = self.s[index]
            self.s[index] = value
            self.assertEqual(result(),(kind,None))
            self.s[index] = saved

    def test_deadline_edges(self):
        def at(edge, times=(4000,6000)):
            return rx.crossing(edge,1000,self.c,self.s,self.x,times)
        self.assertEqual(at(4500,None),"unknown")
        self.assertEqual(at(6000),"unknown")
        for end,key in zip([1000,2000,3000,4000,8000,10000,5000,10500,11000,12000,14000,14001],
                           rx.STAGES,strict=True):
            self.assertEqual(at(end),key)

    def test_queue_bounds(self):
        # One SET, then three GET arrivals during its queue time.
        from itertools import accumulate, combinations
        due = [3,5,9]
        sums = list(accumulate(due, initial=0))
        def charge(a,b):
            return rx.later_wait(due,sums,0,a,b)

        for length in range(11):
            totals = [sum(sum(a <= i for a in due) for i in slots)
                      for slots in combinations(range(10),length)]
            self.assertEqual(rx.state_bounds(charge,0,10,length), (min(totals),max(totals)))
        with self.assertRaises(ValueError):
            rx.state_bounds(charge,0,10,11)

    def test_carryover(self):
        # A SET spans the next arrival on its lane, with one tick
        # queued after that arrival. No delay belongs to other lanes.
        tick = rx.TICK
        commands = [(True,0,24*tick,0,0)] + [(False,0,0,0,0)]*19
        commands += [(False,24*tick,20*tick+rx.ORIGINAL,0,0)]
        b = rx.Blocked(0,commands)
        c,s,x = [0]*19,[0]*30,[0]*43
        c[1],c[18] = tick,24*tick
        s[2],s[11],s[12] = 3*tick,23*tick,24*tick
        x[5:12] = [5*tick,21*tick,22*tick,23*tick,23*tick,23*tick,23*tick]
        x[25:28] = [5*tick,1,1]
        x[28+4] = 16*tick
        b.add(0,True,0,0,c,s,x,24*tick,tick,rx.Coverage([(21*tick,22*tick)]))
        result = b.result
        self.assertEqual(result["n"],1)
        self.assertEqual(result["spare"],tick)
        self.assertEqual(result["SET"]["queue"],tick)
        self.assertEqual(result["states"]["cleanup"],[tick,tick])
        self.assertEqual(sum(result["SET"].values()),4*tick)

    def test_archived_runs(self):
        rows = [json.loads(line) for line in rx.ARCHIVE.read_text().splitlines()]
        rx.verify(rows)
        # Exact counts cited in the narrative, in addition to the tables.
        samples = [r["rx"] for r in rows if "rx" in r]
        self.assertEqual(sum(v["status"]["ok"] for v in samples),768000)
        self.assertEqual(sum(v["minimum"]["late"] for v in samples),3206)
        self.assertEqual(sum(v["before"] for v in samples),2227)
        self.assertEqual(sum(v["first"]["extreme"]["prior"] for v in samples),43138)
        self.assertEqual(sum(v["blocking"]["n"] for v in samples),43192)
        self.assertEqual(sum(v["polls"]["zero"]["calls"] for v in samples),178)
        self.assertEqual(sum(v["polls"]["wait"]["calls"] for v in samples),331)
        self.assertEqual(sum(v["polls"]["wait"]["low"] for v in samples),78)
        self.assertEqual(sum(p["reads"] for v in samples for p in v["polls"].values()),929)
        self.assertEqual(sum(rx.COUNT-r["LOAD"]["in_window"] for r in rows),3)
        out = StringIO()
        with redirect_stdout(out):
            rx.report(rows)
        doc = (ROOT/"docs/receive-clock.md").read_text()
        for table in out.getvalue().strip().split("\n\n"):
            self.assertIn(table,doc)
        row = deepcopy(rows[0])
        row["rx"]["blocking"]["spare"] = row["rx"]["blocking"]["blocked"]+1
        with self.assertRaises(ValueError):
            rx.verify_rx(row)
        for path in [("status","ok"),("worst","consumed"),("worst","returned"),
                     ("first","late","before_poll"),("replay","long","n"),("minimum","max_ns"),
                     ("blocking","SET","queue")]:
            row = deepcopy(rows[0])
            entry = row["rx"]
            for field in path[:-1]:
                entry = entry[field]
            entry[path[-1]] += 1
            with self.assertRaises(ValueError):
                rx.verify_rx(row)


if __name__ == "__main__":
    unittest.main()
