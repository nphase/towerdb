# SPDX-License-Identifier: BUSL-1.1
"""Exercise clock margins, disjoint worker timelines and the two complete live runs."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import attempt_report as report
from live_capture import Peak, ROW, Row
from read_interval import immutable


class Attempts(unittest.TestCase):
    def test_clipping(self):
        p = report.Poller([Peak(10, 100, 50, 30, 1, 0), Peak(120, 180, 55, 0, 3, 0)])
        self.assertEqual(p.overlap(10, 180), (150, 105, 30, 55))
        self.assertEqual(p.overlap(20, 170), (130, 85, 20, 45))
        self.assertEqual(p.overlap(60, 80), (20, 0, 0, 0))
        self.assertEqual(p.overlap(100, 120), (0, 0, 0, 0))
        self.assertEqual(p.overlap(0, 11), (1, 0, 0, 0))
        for first in (Peak(20, 30, 8, 3, 1, 0), Peak(1, 11, 0, 0, 0, 0)):
            with self.assertRaises(ValueError):
                report.Poller([first, Peak(10, 30, 2, 3, 2, 0)])

    def test_shared_intervals(self):
        # An attempt overlaps a second worker and the storage target at
        # different times. Only their common intersection counts.
        pairs = list(report.common_windows([(2, 4), (6, 7), (9, 18)], [(1, 4), (5, 10), (10, 12)]))
        self.assertEqual(pairs, [(2, 4), (6, 7), (9, 10), (10, 12)])
        us = 1000
        a = Peak(10*us, 900*us, 800*us, 0, 0, 0)
        b = Peak(50*us, 470*us, 400*us, 10*us, 3, 0)
        rows = [(SimpleNamespace(slot=i, get=True, finish=100_000_000), None, p) for i, p in enumerate((a, b))]
        separated = report.simultaneous(rows, report.Gaps([(470*us, 910*us)]), 3000)
        self.assertEqual(separated["target"], 1)
        self.assertEqual(separated["triple_ns"], 0)
        together = report.simultaneous(rows, report.Gaps([(220*us, 910*us)]), 3000)
        self.assertEqual(together["triple_ns"], 250*us)
        self.assertEqual(together["triple"], 2)
        self.assertEqual(together["slow_triple"], 1)
        self.assertEqual(together["target_charged"], 1)

    def test_archives(self):
        doc = (ROOT/"docs/attempt-cpu.md").read_text()
        runs = [report.report(report.ARCHIVE/order, order) for order in report.ORDERS]
        for trials in runs:
            self.assertIn("\n".join(report.tables(trials)), doc)
        totals = report.summary(runs)
        self.assertEqual(sum("trace" in t for block in runs for t in block), 8)
        self.assertGreaterEqual(totals["transfer_calls"], 2*48000*8)
        self.assertLessEqual(totals["slow_triple"], totals["slow"])
        self.assertGreater(totals["retry_calls"], 0)
        self.assertEqual((totals["passes"], totals["missed"], totals["late"]), (6, 96, 11159))
        self.assertEqual((totals["plain_priority_wins"], totals["traced_priority_wins"]), (1, 4))
        self.assertEqual((totals["slow"], totals["prior"], totals["slow_triple"]), (109, 76, 109))
        self.assertEqual((totals["long"], totals["charged"], totals["off"], totals["retry"]), (344, 336, 0, 190))
        self.assertEqual((totals["target"], totals["target_charged"], totals["longest_ns"]), (186, 183, 16264084))
        self.assertEqual((totals["dispatch"], totals["dispatch_active"], totals["dispatch_retry"]), (639, 306, 116))
        self.assertEqual((totals["reply"], totals["reply_active"], totals["reply_retry"]), (205, 97, 35))
        with self.assertRaises(ValueError):
            report.summary(runs[::-1])

    def test_read_only_burst(self):
        path = report.ARCHIVE/report.ORDERS[0]/"4-G"
        saved = json.loads((path/"verified.json").read_text())
        stream = saved["recovered"]
        trace = report.read_data(path/"stream.txt", stream["commands"], 2)
        rows = [Row(*v) for v in ROW.iter_unpack(trace[:stream["commands"]*ROW.size])]
        slow = [(r.finish-r.slot*report.NS//3000, r) for r in rows if r.get
                and r.finish-r.slot*report.NS//3000 >= report.SSD_FLOOR]
        self.assertEqual((len(slow), slow[0][1].slot, slow[-1][1].slot), (109, 28099, 28227))
        elapsed, peak = max(slow)
        self.assertEqual((peak.slot, elapsed, peak.finish-peak.sent), (28119, 78080838, 14970334))
        begin = slow[0][1].slot*report.NS//3000
        end = max(r.finish for _, r in slow)
        samples = saved["read_interval"]["samples"]
        before = max((s for s in samples if s["end_ns"] < begin), key=lambda s: s["end_ns"])
        after = min((s for s in samples if s["start_ns"] > end), key=lambda s: s["start_ns"])
        self.assertLess(stream["phases"][0]["last_set_ns"], before["start_ns"])
        self.assertLess(after["end_ns"], stream["phases"][-1]["first_sent_ns"])
        self.assertEqual(immutable(before["owners"]), immutable(after["owners"]))
        self.assertEqual(sum(o["pages_written"] for o in before["owners"]), 50297)
        self.assertEqual(sum(o["commit_generations"] for o in before["owners"]), 8669)
        self.assertTrue(all(not o["publishing"] for o in before["owners"]))


if __name__ == "__main__":
    unittest.main()
