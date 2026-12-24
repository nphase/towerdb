# SPDX-License-Identifier: BUSL-1.1
"""Check storage barriers, overlap attribution and the archived failure as well as successes."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import flush_report as report
import flush_trace as trace
from build_flush_target import change


class Commands(unittest.TestCase):
    def setUp(self):
        # Two concurrent publications and an obsolete-only reclaim.
        self.events = [(0, "W", 1, 2, 3), (0, "F", 3, 4, 19), (1, "F", 4, 5, 12),
                       (0, "R", 5, 6, 10), (2, "R", 6, 7, 8), (1, "W", 12, 13, 16),
                       (1, "F", 16, 17, 18), (0, "W", 19, 20, 21), (0, "F", 21, 22, 23)]

    def parse(self, version=1):
        buf = trace.HEAD.pack(version, 1, len(self.events), 0)
        buf += b"".join(trace.EVENT.pack(i, ord(op), a, b, c) for i, op, a, b, c in self.events)
        row = dict(target_mode="aio", recovered=dict(seconds=1), initial={},
                   final=dict(num_read_ops=[1, 0, 1, 0], num_write_ops=[2, 1, 0, 0]))
        with patch.object(trace, "queue_activity", return_value=(2, 3, 4)):
            return trace.target(buf, row, 0, 24)

    def test_overlap(self):
        t, locate = self.parse()
        self.assertEqual((t["peak"], t["overlapping"], t["reads_during"]), (2, 2, 2))
        self.assertEqual(t["empty"], [0, 1, 0, 0])
        self.assertEqual(t["hold"], {"W": 3, "R": 2, "F": 4})
        self.assertEqual(t["flush_by_second"], [4])
        self.assertEqual([locate(n) for n in (2, 3, 5, 7, 19)], ["outside", "F", "R", "outside", "W"])

    def test_invalid_trace(self):
        with self.assertRaisesRegex(ValueError, "header"):
            self.parse(2)
        for i, bad, why in [(1, (0, "F", 3, 4, 0), "incomplete"),
                            (1, (0, "F", 3, 4, 4), "completion path"),
                            (5, (1, "W", 11, 12, 14), "overlapping write"),
                            (7, (2, "W", 19, 20, 21), "missing or misplaced"),
                            (7, (0, "W", 16, 20, 21), "overlapping submissions")]:
            with self.subTest(bad=bad):
                saved = self.events[i]
                self.events[i] = bad
                with self.assertRaisesRegex(ValueError, why):
                    self.parse()
                self.events[i] = saved

    def test_sync_time(self):
        calls = trace.Calls([100, 120, 135], [120, 130, 170], b"FRF")
        self.assertEqual([calls.flush_until(n) for n in (80, 100, 106, 120, 128, 135, 140, 170, 200)],
                         [0, 0, 6, 20, 20, 20, 25, 55, 55])

    def test_unexpected_source(self):
        for text in ("", "twice twice"):
            with self.assertRaisesRegex(ValueError, "unexpected SPDK"):
                change(text, "twice", "x")


class Archive(unittest.TestCase):
    def test_faults(self):
        path = report.ARCHIVE/"faults.jsonl"
        report.faults(path)
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp)/"faults.jsonl"
            bad.write_text(path.read_text().replace('"acknowledged": false', '"acknowledged": true', 1))
            with self.assertRaisesRegex(ValueError, "acknowledgment"):
                report.faults(bad)

    def test_metrics(self):
        rows = [json.loads(line) for line in (report.ARCHIVE/"stats.jsonl").read_text().splitlines()]
        self.assertEqual([(r["runtime"], len(r["owners"])) for r in rows],
                         [("native", 1), ("seastar", 1), ("native", 4)])
        for row in rows:
            report.validate_stats(row)
        rows[-1]["owners"][2]["stats"]["flush_commands"] -= 1
        with self.assertRaisesRegex(ValueError, "physical commands"):
            report.validate_stats(rows[-1])

    def test_replay(self):
        doc = (root/"docs/flush-target.md").read_text()
        for name in ("pilot", "initial", "minute"):
            rows = report.series(report.ARCHIVE/name, pilot=name == "pilot",
                                 initial=name == "initial", replay=name == "pilot")
            if name == "initial":
                self.assertEqual(rows["2-A"][0]["interrupted"]["acknowledged_sets"], 22433)
                self.assertIsNone(rows["2-A"][1])
            if name != "pilot":
                output = StringIO()
                with redirect_stdout(output):
                    report.report(rows)
                self.assertIn(output.getvalue().strip(), doc)

    def test_tampering(self):
        folder = report.ARCHIVE/"initial/1-I"
        source = report.read(folder/"verified.json")
        timing = report.read(folder/"timing.json")
        path = folder/"stream.txt"
        for what in ("cold", "queued", "counter", "overlap", "window", "generation"):
            with self.subTest(what=what):
                d = deepcopy(source)
                t = deepcopy(timing)
                if what == "cold":
                    d["recovery_bytes"][0] += 8192
                elif what == "queued":
                    t["deadline"]["blocked"] += 1
                elif what == "counter":
                    t["flushes"][0] -= 2
                elif what == "overlap":
                    t["reads_during"] = 1
                elif what == "window":
                    d["recovered"]["owner_counts"]["sets_in_window"][0] += 1
                    d["recovered"]["owner_counts"]["sets_in_window"][1] -= 1
                else:
                    d["load"]["msetnx_by_owner"][0] += 1
                with self.assertRaises(ValueError):
                    report.complete(d, path, 60)
                    report.timing(t, d, path)


if __name__ == "__main__":
    unittest.main()
