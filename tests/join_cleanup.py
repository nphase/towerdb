# SPDX-License-Identifier: BUSL-1.1
"""Keep the shared-publication counters, deadlines and restart evidence consistent."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys
import tempfile
import unittest

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import join_report as report
import recovery_audit


class CleanupSet(unittest.TestCase):
    def test_shared(self):
        row = report.read(report.ARCHIVE/"minute"/"2-J"/"verified.json")
        self.assertGreater(report.publication(row, True)[0], 0)
        for field, value in (("reclaim_sets", 0), ("reclaim_set_probes", -1),
                             ("joined_sets", -1), ("pages_written", 1)):
            bad = deepcopy(row)
            bad["owners"][0][field] = value
            with self.assertRaises(ValueError):
                report.publication(bad, True)
        with self.assertRaises(ValueError):
            report.publication(row, False)

    def test_burst(self):
        runs = report.rows(report.ARCHIVE/"burst.jsonl")
        self.assertEqual(sum(row["checked"] for row in runs), 480)
        self.assertEqual(len(list(report.bursts(runs))), 4)
        for field in ("shared", "wraps", "checked", "groups"):
            broken = deepcopy(runs)
            broken[0][field] = 0
            with self.assertRaises(ValueError):
                list(report.bursts(broken))

    def test_audit_failures(self):
        row = report.read(report.ARCHIVE/"minute"/"2-J"/"verified.json")
        audit, written = row["audit"], row["recovery_bytes"]
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            recovery_audit.record(directory, audit, written, written, row["recovered"])
            path = directory/"audit-failure.json"
            self.assertFalse(path.exists())
            cases = (("checkpoints", "cleaning"), ("keys", "key count"), ("pages_written", "page count"),
                     ("commit_generations", "late recovery commit"), ("storage_refusals", "storage refusal"),
                     ("ring_start_pct", "configuration"), (None, "late recovery writes"))
            for field, reason in cases:
                bad, stopped = deepcopy(audit), written.copy()
                if field:
                    bad["state"][field] += 1
                else:
                    stopped[0] += 4096
                with self.assertRaisesRegex(ValueError, reason):
                    recovery_audit.record(directory, bad, written, stopped, row["recovered"], joining=True)
                failure = report.read(path)
                self.assertIn(reason, failure["error"])
                self.assertEqual(failure["audit"], bad)
                self.assertEqual(failure["stopped_bytes"], stopped)
                self.assertEqual(failure["recovered"], row["recovered"])
                self.assertTrue(failure["joining"])
                self.assertFalse((directory/"verified.json").exists())

    def test_cleanup_boundary(self):
        rows = report.rows(report.ARCHIVE/"boundary.jsonl")
        self.assertEqual(list(report.boundary(rows)), [
            (15683, 15683, 0, "pass"), (15684, 15672, 4096, "rejected")])
        for i in (0, 1):
            for key in ("pages", "generation", "indexed"):
                broken = deepcopy(rows)
                broken[i]["audit"]["end"][0][key] += 1
                with self.assertRaises(ValueError):
                    list(report.boundary(broken))
            broken = deepcopy(rows)
            broken[i]["written"][0] ^= 4096
            with self.assertRaises(ValueError):
                list(report.boundary(broken))

    def test_idle(self):
        row = report.read(report.ARCHIVE/"idle"/"1-S"/"verified.json")
        self.assertEqual(report.settled(row)[1:3], (1949, 80187392))
        for field in ("cold", "state", "hold", "flush", "pending", "generation", "bytes"):
            broken = deepcopy(row)
            if field == "cold":
                broken["recovery_bytes"][0] += 4096
            elif field == "state":
                broken["settlement"]["verified"][0]["ring_cleanup_pending"] = 1
            elif field == "hold":
                broken["settlement"]["verified_ns"] = broken["settlement"]["quiet_ns"] + 10
            elif field == "flush":
                broken["nvme"][0]["flush_commands"] -= 1
                broken["nvme"][1]["flush_commands"] += 1
            elif field == "pending":
                broken["nvme"][2]["data_pending"] += 1
            elif field == "generation":
                broken["audit"]["start"][0]["generation"] -= 1
            elif field == "bytes":
                broken["controller_bytes"][0] += 4096
            with self.assertRaises(ValueError, msg=field):
                report.settled(broken)

    def test_documented(self):
        out = StringIO()
        with redirect_stdout(out):
            report.results(report.ARCHIVE)
        self.assertIn("| 4-J | failed | 4,131.389 |", out.getvalue())
        self.assertIn(out.getvalue().strip(), (root/"docs/join-cleanup.md").read_text())


if __name__ == "__main__":
    unittest.main()
