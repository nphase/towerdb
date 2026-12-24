# SPDX-License-Identifier: BUSL-1.1
"""Reject inconsistent archived interruption, value and I/O evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import offline_cut_report as report

LANES = report.ARCHIVE/"lanes/1-owner"


class Interrupted(unittest.TestCase):
    def setUp(self):
        self.stopped = report.read(LANES/"offline-cut.json")
        self.online = report.read(LANES/"interrupted.json")["recovered"]

    def test_transcript(self):
        for key in ("complete", "witness_sha256", "checked", "acknowledged_sets", "bitmap_bytes", "index"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                report.verify(LANES, dict(self.stopped, **{key: None}), self.online)
        for key in ("target_writes", "read_bytes", "sets", "changed"):
            changed = deepcopy(self.stopped)
            changed[key][0] += 1
            with self.subTest(key=key), self.assertRaises(ValueError):
                report.verify(LANES, changed, self.online)
        for key in ("offset", "previous", "attempted", "physical", "outcome"):
            changed = deepcopy(self.stopped)
            changed["pending"][0][key] = -1
            with self.subTest(key=key), self.assertRaises(ValueError):
                report.verify(LANES, changed, self.online)
        changed = deepcopy(self.online)
        changed["interrupted"]["prefix"][0] += 1
        with self.assertRaises(ValueError):
            report.verify(LANES, self.stopped, changed)
        with self.assertRaises(ValueError):
            report.verify(LANES, self.stopped, dict(self.online, deadlines={}))

    def test_per_id(self):
        # Even with unchanged totals and owner counters the IDs must agree.
        online = deepcopy(self.online)
        online["pending_outcomes"][0]["offset"] += 1
        with self.assertRaisesRegex(ValueError, "different outcome"):
            report.verify(LANES, self.stopped, online)
        source = report.ARCHIVE/"seastar-8"
        installed = report.read(source/"offline-replacement.json")
        reopened = report.read(source/"verified.json")["recovered"]
        report.verify(source, installed, reopened, 1)
        with self.assertRaisesRegex(ValueError, "controller reads"):
            report.verify(source, installed, reopened, 0)

    def test_command(self):
        cmd = [sys.executable, "-B", ROOT/"tools/compare_cut.py", LANES/"stream.txt",
               LANES/"offline-cut.json", LANES/"reference.json"]
        output = json.loads(subprocess.check_output(cmd, timeout=30))
        self.assertIs(output["complete"], False)
        self.assertEqual(output["checked"], 16000)
        cmd[3] = report.ARCHIVE/"pause/1-G/stream.txt"
        bad = subprocess.run(cmd, capture_output=True, timeout=30)
        self.assertTrue(bad.returncode and not bad.stdout and b"comparison failed" in bad.stderr)

    def test_table(self):
        doc = (ROOT/"docs/offline-cut.md").read_text()
        for folder in (report.ARCHIVE, report.ARCHIVE/"repeat"):
            output = StringIO()
            with redirect_stdout(output):
                report.results(folder)
            self.assertIn(output.getvalue().strip(), doc)
        receipts = [report.read(p) for p in report.ARCHIVE.rglob("offline-cut.json")]
        self.assertEqual(len(receipts), 12)
        self.assertEqual(sum(r["checked"] for r in receipts), 72000)
        self.assertEqual(sum(r["acknowledged_sets"] for r in receipts), 17586)
        outcomes = [a["outcome"] for r in receipts for a in r["pending"]]
        self.assertEqual((len(outcomes), outcomes.count("previous"), outcomes.count("attempted")), (39, 13, 26))


if __name__ == "__main__":
    unittest.main()
