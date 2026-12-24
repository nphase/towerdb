# SPDX-License-Identifier: BUSL-1.1
"""Reject broken poll summaries and cross-check prior-reply bounds against individual waits."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import random
import re
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import poll_report as report
from live_capture import ROW, Row, read_data
from stream_check import verify


def groups(path, name):
    return [report.fields(s.split()[1:]) for s in path.read_text().splitlines() if s.startswith(name+" ")]


class ReplyPoll(unittest.TestCase):
    def test_archives(self):
        data = report.runs(report.ARCHIVE)
        self.assertEqual("".join(a["name"][-1] for a in data), "SRIBBIRS")
        self.assertEqual(sum(a["r"]["checked"] for a in data), 128000)
        self.assertEqual(sum(a["d"]["gets"] for a in data), 1224000)
        self.assertEqual(sum(a["d"]["late"] for a in data), 122035)
        self.assertEqual(sum(a["d"]["missed_seconds"] for a in data), 439)
        self.assertEqual(sum(a["bounds"]["still_missed"] for a in data), 437)
        self.assertEqual(sum(a["bounds"]["rtt"] for a in data), 370)
        self.assertEqual(sum(a["prior"] for a in data), 5551)
        self.assertEqual(sum(a["sets"] for a in data), 216000)
        self.assertEqual(sum(a["d"]["final_backlog"] for a in data), 3)
        self.assertTrue(all(not a["d"]["meets_get_p99"] for a in data))
        for i, a in enumerate(data):
            if 0 < i < len(data)-1:
                control = data[0 if i < 4 else -1]
                self.assertGreater(a["d"]["late"], control["d"]["late"])
                self.assertLess(a["p"]["cpu_ns"], control["p"]["cpu_ns"])
        self.assertTrue(all(a["r"]["turnover"]["in_window"] for a in data))
        output = StringIO()
        with redirect_stdout(output):
            report.report(data)
        doc = (ROOT/"docs/poll-policy.md").read_text()
        for table in output.getvalue().strip().split("\n\n"):
            self.assertIn(table, doc)

    def test_corrupt(self):
        text = (report.ARCHIVE/"2-R/stream.txt").read_text()
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/"stream.txt"
            for old, new in [(r"poll_policy=2", "poll_policy=5"), (r"poll_policy=2", "poll_policy=3"),
                             (r"poll_policy=2 ", ""), (r"POLL_POLICY .*\n", ""),
                             (r"cpu_ns0=\d+", "cpu_ns0=0"), (r"wall_ns1=\d+", "wall_ns1=1"),
                             (r"attempts1=\d+", "attempts1=1"), (r"want_read0=\d+", "want_read0=0"),
                             (r"ready0=\d+", "ready0=999999999"), (r"max_wait_ns0=\d+", "max_wait_ns0=0"),
                             (r"late_wakes1=\d+", "late_wakes1=999999999"),
                             (r"max_late_ns1=\d+", "max_late_ns1=999999999999"),
                             (r"POLL_POLICY ", "POLL_POLICY extra=1 "), (r"poll_policy=2", "poll_policy=2 due_sends=2")]:
                with self.subTest(old=old, new=new):
                    changed = re.sub(old, new, text, count=1)
                    self.assertNotEqual(text, changed)
                    path.write_text(changed)
                    with self.assertRaises(ValueError):
                        verify(path, deadlines=True)

    def test_wait_bound(self):
        threshold = report.SSD_FLOOR
        rng = random.Random(47)
        # Use exact ranks as ceilings. Each sequence includes waits on
        # both sides of the threshold and some dispatch delay after them.
        def ranks(arrivals):
            n = len(arrivals)
            elapsed = sorted(a+b+c for a, b, c in arrivals)
            return dict(samples=n, p99_ns=elapsed[-1-n//100], p999_ns=elapsed[-1-n//1000],
                        dispatch_p99_ns=sorted(a+b for a, b, _ in arrivals)[-1-n//100], max_ns=elapsed[-1])
        for i in range(32):
            windows = []
            all_reads = []
            for _ in range(3):
                batch = [(rng.choice([0, 0, 1, threshold-1, threshold, threshold*i//5]),
                          rng.randrange(200000), rng.randrange(200000)) for _ in range(1000)]
                windows.append(dict(ranks(batch), gets=len(batch), late=sum(sum(v) >= 250000 for v in batch),
                                    blocked_ns=sum(a for a, _, _ in batch), other_ns=sum(b for _, b, _ in batch)))
                all_reads.extend(batch)
            waits = [a for a, b, c in all_reads if a and a+b+c >= 250000]
            bound = report.prior_floor(ranks(all_reads), windows, dict(blocked=len(waits), blocked_ns=sum(waits)))
            self.assertLessEqual(bound, sum(w >= threshold for w in waits))
            if i > 6:
                self.assertGreater(bound, 0)

    def test_real_waits(self):
        path = report.ARCHIVE.parent/"attempt-cpu/GTTGTGGT/4-G/stream.txt"
        if not path.exists():
            self.skipTest("attempt recording not available")
        raw = read_data(path, 48000, 2)
        records = (Row(*v) for v in ROW.iter_unpack(raw[:48000*ROW.size]))
        exact = sum(r.get and r.previous-r.slot*10**9//3000 >= report.SSD_FLOOR for r in records)
        self.assertEqual(exact, 76)
        bound = report.prior_floor(groups(path, "GET")[0], groups(path, "WINDOW"), groups(path, "GET_LATE")[0])
        self.assertLessEqual(bound, exact)


if __name__ == "__main__":
    unittest.main()
