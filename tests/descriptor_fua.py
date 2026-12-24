# SPDX-License-Identifier: BUSL-1.1
"""Verify the descriptor comparison, including actual wire commands in the pilot."""
from contextlib import redirect_stdout
from copy import deepcopy
import gzip
import json
from io import StringIO
from pathlib import Path
import sys
import tempfile
import unittest

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import flush_trace as trace
from flush_report import timing
import fua_report as report


class Descriptor(unittest.TestCase):
    def test_initiator(self):
        folder = report.ARCHIVE/"pair"
        runs = report.study(folder, pair=True)
        self.assertTrue(all(runs.values()))
        setup = report.read(folder/"setup.json")
        self.assertEqual(setup["binaries"]["towerd"], report.samples(report.ARCHIVE/"samples.jsonl")[0]["binary"])
        counts = [c for data in runs.values() for c in data[2]["initiator"].values()]
        self.assertTrue(all(c["commands"] == c["physical"] for c in counts))
        self.assertEqual([sum(c[k] for c in counts) for k in ("commands", "slow", "gaps")],
                         [1_267_661, 5_844, 4_948])
        out = StringIO()
        with redirect_stdout(out):
            report.report(runs)
        self.assertIn(out.getvalue().strip(), (root/"docs/descriptor-fua.md").read_text())
        for name, data in runs.items():
            row = report.read(folder/name/"verified.json")
            trace = deepcopy(data[2])
            trace["service"]["descriptor"]["commands"] -= 1
            with self.assertRaisesRegex(ValueError, "wrong target service counts"):
                report.initiator(row, trace)
            row["nvme"][0]["flush_slow_gap"] = row["nvme"][0]["flush_slow"]+1
            with self.assertRaisesRegex(ValueError, "invalid initiator counters"):
                report.initiator(row, data[2])

    def test_delayed_completion(self):
        # On this repeat the first control flush was also slow.
        runs = report.pauses(report.ARCHIVE/"repeat")
        self.assertEqual(runs[0]["final"]["flush_slow"], 2)
        runs[0]["final"]["flush_slow"] -= 1
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp)/"pauses.jsonl").write_text("\n".join(map(json.dumps, runs)))
            with self.assertRaisesRegex(ValueError, "missed delayed completion"):
                report.pauses(Path(tmp))

    def test_sensitivity(self):
        # Slot 0 is a SET. Slots 20 and 40 are later GETs on socket 0.
        # Give the SET 10 ms, then each GET 1 ms dispatch and 8 ms RTT.
        # All other sockets finish immediately.
        buf = bytearray(trace.START.pack(1))
        last = 0
        for i in range(41):
            due = i*trace.NS//trace.RATE
            sent = done = due
            if i % 20 == 0:
                sent = max(due, last) + (1_000_000 if i else 0)
                last = done = sent + (8_000_000 if i else 10_000_000)
            buf.extend(trace.CLIENT.pack(sent, done, 0, 0))
        s = report.replay_gets(buf)
        due = 40*trace.NS//trace.RATE
        self.assertEqual(s["actual"]["p99"], 28_000_000-due)
        self.assertEqual(s["free_sets"]["p99"], 20*trace.NS//trace.RATE+18_000_000-due)
        self.assertEqual(s["direct_gets"]["p99"], 20*trace.NS//trace.RATE+16_000_000-due)
        self.assertEqual(s["rtt"]["p99"], 8_000_000)

    def test_archive(self):
        report.faults(report.ARCHIVE)
        report.pauses(report.ARCHIVE)
        prior = report.samples(report.ARCHIVE/"before.jsonl", fixed=False)
        after = report.samples(report.ARCHIVE/"samples.jsonl")
        self.assertNotEqual(prior[0]["binary"], after[0]["binary"])
        with self.assertRaisesRegex(ValueError, "sampling regression"):
            report.samples(report.ARCHIVE/"before.jsonl")
        pilot = report.study(report.ARCHIVE/"pilot", pilot=True, replay=True)
        self.assertEqual(len(pilot), 2)
        data = report.study(report.ARCHIVE/"minute")
        self.assertEqual(len(data), 8)
        self.assertIsNone(data["5-a"])
        self.assertIsNone(data["8-A"][5])
        with self.assertRaisesRegex(ValueError, "different INFO snapshots"):
            report.traffic(report.read(report.ARCHIVE/"minute/8-A/verified.json"))
        cut = report.read(report.ARCHIVE/"minute/5-a/interrupted.json")["recovered"]
        self.assertEqual(cut["interrupted"]["acknowledged_sets"], 16051)
        self.assertEqual(cut["pending_attempted"], 15)
        self.assertEqual(cut["pending_previous"] + cut["pending_indistinguishable"], 0)
        self.assertEqual(cut["checked"], 16000)
        runs = [*data.values(), *report.study(report.ARCHIVE/"pair", pair=True).values()]
        clocks = [arm[2] for arm in runs if arm and arm[2]]
        self.assertEqual(len(clocks), 6)
        self.assertEqual(sum(t["tail"]["prior"] for t in clocks), 278507)
        self.assertEqual([sum(t["sensitivity"][k]["long"] for t in clocks)
                          for k in ("actual", "free_sets", "rtt")], [279606, 36901, 2092])
        self.assertEqual(sum(arm[0]["checked"] for arm in runs if arm)+cut["checked"], 160000)
        out = StringIO()
        with redirect_stdout(out):
            report.report(data)
        self.assertIn(out.getvalue().strip(), (root/"docs/descriptor-fua.md").read_text())

    def test_misplaced(self):
        arm = report.ARCHIVE/"pilot/2-P"
        row = report.read(arm/"verified.json")
        raw = bytearray(gzip.decompress((arm/"bdev.bin.gz").read_bytes()))
        clock = gzip.decompress((arm/"client.bin.gz").read_bytes())
        start, = trace.START.unpack_from(clock)
        span = 3*trace.NS + row["recovered"]["deadlines"]["drain_ns"]
        # Replay the pilot with the additional target service counters.
        stats, _ = trace.target(raw, dict(row, nvme=[]), start, span)
        service = stats["service"]
        self.assertEqual(service["descriptor"]["commands"], sum(stats["forced"]))
        self.assertEqual(service["data"]["commands"], sum(stats["writes"])-sum(stats["forced"]))
        self.assertEqual(service["read"]["commands"], sum(stats["reads"])-sum(row["initial"]["num_read_ops"]))
        self.assertEqual(service["flush"]["commands"], sum(stats["flushes"]))
        # A control must reject the wire bit. The treatment must reject
        # a missing bit, a forced data write and an omitted data flush.
        with self.assertRaises(ValueError):
            trace.target(raw, dict(row, descriptor_fua=False), start, span)
        events = list(trace.EVENT.iter_unpack(memoryview(raw)[trace.HEAD.size:]))
        for old, new in (("P", "W"), ("W", "P"), ("F", "W")):
            i = next(i for i, event in enumerate(events) if event[1] == ord(old))
            position = trace.HEAD.size + i*trace.EVENT.size
            owner, code, *times = events[i]
            trace.EVENT.pack_into(raw, position, owner, ord(new), *times)
            with self.assertRaises(ValueError):
                trace.target(raw, row, start, span)
            trace.EVENT.pack_into(raw, position, owner, code, *times)

    def test_accounting(self):
        arm = report.ARCHIVE/"pilot/2-P"
        row = report.read(arm/"verified.json")
        t = report.read(arm/"timing.json")
        for key in ("forced", "flushes", "writes"):
            bad = deepcopy(t)
            bad[key][1] -= 1
            with self.assertRaises(ValueError):
                timing(bad, row, arm/"stream.txt")
        with self.assertRaises(ValueError):
            report.commands(row, dict(t, descriptors=t["descriptors"]+1))
        # Untraced runs also require sufficient barriers for every new
        # descriptor seen in the offline scan.
        bad = deepcopy(row)
        bad["audit"]["start"][0]["generation"] += 5
        with self.assertRaises(ValueError):
            report.commands(bad, None)
        for field in ("joined_sets", "ring_relocated_pages", "ring_async_commits"):
            bad = deepcopy(row)
            bad["owners"][0][field] += 1
            with self.assertRaises(ValueError):
                report.traffic(bad)


if __name__ == "__main__":
    unittest.main()
