# SPDX-License-Identifier: BUSL-1.1
"""Match all six controller trials, both runtimes and the conservative capacity projection."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import headroom_report as report


class Headroom(unittest.TestCase):
    def test_archives(self):
        data = report.runs(report.ARCHIVE)
        self.assertEqual(len(data), 6)
        self.assertEqual(sum(a["waiting"][-2] for a in data), 162000)
        self.assertTrue(all(a["r"]["turnover"]["in_window"] for a in data))
        self.assertEqual(sum(a["r"]["checked"] for a in data), 96000)
        self.assertEqual(sum(a["prior"] for a in data), 1154)
        self.assertEqual(sum(a["bounds"]["rtt"] for a in data), 155)
        self.assertEqual(sum(a["bounds"]["still_missed"] for a in data), 160)
        self.assertTrue(all(a["bounds"]["still_missed"] == a["latency"][-1] for a in data))
        for i, j in ((1, 0), (4, 5)):
            self.assertLess(data[i]["total"], data[j]["total"])
            self.assertLess(data[i]["commits"], data[j]["commits"])
            self.assertLess(data[i]["moved"], data[j]["moved"])
        out = StringIO()
        with redirect_stdout(out):
            report.report(data, report.rows(report.ARCHIVE/"runtime.jsonl"), report.rows(report.ARCHIVE/"wave.jsonl"))
        doc = (ROOT/"docs/headroom.md").read_text()
        for table in out.getvalue().strip().split("\n\n"):
            self.assertIn(table, doc)

    def test_waves(self):
        def records():
            return report.rows(report.ARCHIVE/"wave.jsonl")

        totals = report.waves(records())
        self.assertEqual(len(totals), 6)
        for key in ("ring_indexed_pages", "ring_trigger_pages", "checkpoint_retired_pages",
                    "pages_written", "ring_relocated_pages", "storage_refusals"):
            data = records()
            data[1]["stages"][2]["sample"][key] += 1
            with self.assertRaises(ValueError):
                report.waves(data)
        data = records()
        data[-1]["after"][0] -= 4096
        with self.assertRaises(ValueError):
            report.waves(data)
        data = records()
        data[2]["final"]["checkpoint_active_pages"] += 1
        with self.assertRaises(ValueError):
            report.waves(data)

    def test_thresholds(self):
        for phase in ("initial", "settled"):
            for field in ("trigger_pages", "indexed_pages"):
                row = report.read(report.ARCHIVE/"2-H/verified.json")
                self.assertEqual(len(report.thresholds(row, "H")), 4)
                with self.assertRaises(ValueError):
                    report.thresholds(row, "F")
                row["headroom"][phase][2][field] -= 1
                with self.assertRaises(ValueError):
                    report.thresholds(row, "H")

    def test_full_pass(self):
        row = report.read(report.ARCHIVE/"2-H/verified.json")
        limits = report.thresholds(row, "H")
        idle = report.settled(row, thresholds=limits)
        with self.assertRaises(ValueError):
            report.settled(row, thresholds=[row["pages_per_owner"]]*4)
        row["pass"]["final"]["bytes_written"][3] += 4096
        with self.assertRaises(ValueError):
            report.verify_pass(row, "full", dict(stale_pages=idle[3]))

    def test_cross_runtime(self):
        records = report.rows(report.ARCHIVE/"runtime.jsonl")
        with self.assertRaises(ValueError):
            report.runtime(records[:-1])
        records[1]["cold_threshold"] = 432
        with self.assertRaises(ValueError):
            report.runtime(records)


if __name__ == "__main__":
    unittest.main()
