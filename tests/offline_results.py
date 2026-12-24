# SPDX-License-Identifier: BUSL-1.1
"""Reject changed cold-scan receipts, controller counters and full-range reports."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import offline_report as report
import recovery_audit


class Offline(unittest.TestCase):
    def test_changed_receipt(self):
        row = report.read(report.ARCHIVE/"2-D"/"verified.json")
        scan = row["audit"]["offline"]
        for key in ("checked", "first", "commands", "ttl_ms", "bitmap_bytes", "index", "digest", "seed_sha256"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                report.match(dict(scan, **{key: None}), row["recovered"], "standard")
        for key in ("persistent", "indexed", "retained", "absent", "scan_reads", "generation", "owner"):
            audit = deepcopy(row["audit"])
            audit["offline"]["owners"][0][key] += 5
            with self.subTest(key=key), self.assertRaises(ValueError):
                recovery_audit.validate(audit, row["recovery_bytes"], row["recovered"]["owner_counts"])
        audit = deepcopy(row["audit"])
        audit["offline"]["target_writes"][2] = 4096
        with self.assertRaises(ValueError):
            recovery_audit.validate(audit, row["recovery_bytes"], row["recovered"]["owner_counts"])

    def test_boundary(self):
        records = report.rows(report.ARCHIVE/"boundary.jsonl")
        self.assertEqual(len(report.thresholds(records)), 2)
        for name in ("before", "after"):
            bad = deepcopy(records)
            bad[1][name]["owners"][0]["generation"] -= 1
            with self.assertRaises(ValueError):
                report.thresholds(bad)

    def test_range(self):
        sample = report.read(report.ARCHIVE/"schedule.json")
        for key in sample:
            bad = dict(sample)
            bad[key] = 0 if key == "elapsed_ns" else bad[key]+1
            with self.subTest(key=key), self.assertRaises(ValueError):
                report.schedule(bad)

    def test_report(self):
        out = StringIO()
        with redirect_stdout(out):
            report.results(report.ARCHIVE)
        self.assertIn(out.getvalue().strip(), (ROOT/"docs/offline-live.md").read_text())


if __name__ == "__main__":
    unittest.main()
