# SPDX-License-Identifier: BUSL-1.1
"""Replay both real index layouts, cold opens and every mixed minute."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import compact_report as report

folder = report.ARCHIVE


class CompactIndex(unittest.TestCase):
    def test_archive(self):
        output = StringIO()
        with redirect_stdout(output):
            report.report(folder)
        doc = (root/"docs/compact-index.md").read_text()
        tables = output.getvalue().strip().split("\n\n")
        self.assertEqual(len(tables), 5)
        for table in tables:
            self.assertIn(table, doc)

    def test_populations(self):
        scan = report.parse((folder/"routes.json").read_text())
        pair = [report.read(folder/f"{kind}.json") for kind in ("standard", "compact")]
        for path in (("lookup", "hits"), ("miss", "probes"), ("erase", "deleted"),
                     ("verify", "swap_kib"), ("counts", 1)):
            bad = deepcopy(pair)
            bad[1][path[0]][path[1]] += 1
            self.assertRaises(ValueError, report.indexes, scan, bad)
        pair[1]["bytes"] = pair[0]["bytes"]
        self.assertRaises(ValueError, report.indexes, scan, pair)

    def test_traffic(self):
        runs = report.rows(folder/"live.jsonl")
        for label in ("load", "verify"):
            for field in ("controller_writes", "opening_reads", "closing_reads", "nvme_reads"):
                bad = deepcopy(runs)
                bad[0][label][field][0] += 1
                self.assertRaises(ValueError, report.live, bad)
        runs[0]["verify"]["compact"] = False
        self.assertRaises(ValueError, report.live, runs)
        aliases = report.rows(folder/"collisions.jsonl")
        self.assertRaises(ValueError, report.aliases, aliases[:-1])
        aliases[1]["reads"][1] += 1
        self.assertRaises(ValueError, report.aliases, aliases)

    def test_mixed(self):
        trial = folder/"minute"
        first = report.read(trial/"1-S/verified.json")
        first["index_bytes"] -= 2
        with patch.object(report, "read", return_value=first):
            with self.assertRaisesRegex(ValueError, "changed fixture"):
                next(report.mixed(trial))


if __name__ == "__main__":
    unittest.main()
