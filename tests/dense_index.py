# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the peak owner, cold NVMe comparisons and scheduled deadlines."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys
import unittest

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import dense_report as report


class Dense(unittest.TestCase):
    def test_profile(self):
        full = report.parse(report.FULL.read_text())
        profile = report.read(report.ARCHIVE/"profile.json")
        measured = list(report.profile(profile, full))
        self.assertEqual([r[5] for r in measured], [96, 83, 192, 174])
        self.assertEqual([r[2] for r in measured], [44, 44, 58, 58])
        self.assertEqual(profile["routed"], 1_562_609_288)
        for bad in (dict(profile, owner=35), dict(profile, hash_sum=0),
                    dict(profile, routed=profile["keys"]-1)):
            with self.assertRaises(ValueError):
                list(report.profile(bad, full))
        for field in ("until_empty", "until_no_crossing"):
            bad = deepcopy(profile)
            bad["dense"][field][1] += 1
            with self.assertRaises(ValueError):
                list(report.profile(bad, full))

    def test_width(self):
        for bits in range(43, 52):
            span = 1 << (bits-12)
            self.assertEqual(report.tag_bits(span+1, dense=True), 59-bits)
            if bits != 51:
                self.assertEqual(report.tag_bits(span+2, dense=True), 58-bits)
        with self.assertRaises(ValueError):
            report.tag_bits((1 << 39)+2, dense=True)

    def test_cold(self):
        rows = report.rows(report.ARCHIVE/"live.jsonl")
        for field, bad in (("hit_reads", [0]*4), ("tag_bits", 14), ("misses", 0), ("dense", False)):
            changed = deepcopy(rows)
            changed[1]["verify"][field] = bad
            with self.assertRaises(ValueError):
                report.live(changed, dense=True)

    def test_spans(self):
        bins = report.parse(report.FULL.read_text())["bins"]
        cases = report.rows(report.ARCHIVE/"spans.jsonl")
        report.spans(cases, bins)
        for field, value in (("pages", 32), ("fault_byte", 271), ("crc_rejections", 2),
                             ("tag_bits", 16), ("cold_bytes", 4096), ("cold", [1, 1, 1, 0])):
            bad = deepcopy(cases)
            bad[3][field] = value
            with self.assertRaises(ValueError):
                report.spans(bad, bins)

    def test_churn(self):
        folder = report.ARCHIVE/"minute"
        runs = list(report.mixed(folder, "CDDC"))
        for name, row, _, peak in runs:
            self.assertEqual(row["checked"], 16000)
            self.assertTrue(row["turnover"]["in_window"])
            self.assertGreaterEqual(peak, row["deadlines"]["final_backlog"])
            sample = report.read(folder/name/"verified.json")
            report.activity(sample)
            first = sample["nvme"][0]
            first["read_slow_gap"] = first["read_slow"]+1
            with self.assertRaises(ValueError):
                report.activity(sample)

    def test_documented(self):
        out = StringIO()
        with redirect_stdout(out):
            report.report(report.ARCHIVE)
        self.assertIn(out.getvalue().strip(), (root/"docs/dense-index.md").read_text())


if __name__ == "__main__":
    unittest.main()
