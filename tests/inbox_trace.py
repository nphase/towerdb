# SPDX-License-Identifier: BUSL-1.1
"""Replay successful and refused TLS traces, then check the larger control series."""
from contextlib import redirect_stdout
import gzip
from io import StringIO
import json
import os
from pathlib import Path
import shutil
import struct
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from inbox_report import REQUEST, SOCKET, analyze, pressure, publications
from inbox_series import ARCHIVE, report
from live_schedule import Versions, writes
from live_stages import socket_recording


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent socket timing")


# Timestamps for members of a publication can differ at submission.
# Count only the interval shared by both. Two queues overlapping the
# same publication still represent two requests' worth of waiting.
first = (10, 16, 17, 19, 20)
second = (25, 28, 29, 31, 32)
pub = publications([first, second, (11, *first[1:])], [(5, 30), (14, 18), (20, 25)])
assert pub["sizes"] == [1, 1] + [0]*6 and pub["ns"] == 16 and pub["queued_ns"] == 18
assert pub["phases"] == dict(data=8, flush=2, descriptor=4, final_flush=2)
for records in ([first]*9, [first, (12, 15, 17, 19, 20)], [first, (19, *second[1:])],
                [(14, 13, 17, 19, 20)]):
    reject(publications, records, [])

# Never conflate unknown routes with the cross-owner backlog. A verified
# completion at the same instant as a dispatch frees capacity first.
p = pressure([(10, 1, False, 0), (11, -1, False, 0), (11, 1, True, 1),
              (12, 1, False, 2), (14, -1, False, 2)], 13, [1, 0, None], 1)
assert p["peak"] == p["end"] == 2 and p["end_forwarded"] == p["end_unknown"] == p["end_sets"] == 1

# Preserve a diagnostic even on an interrupted run. Failure to write the
# diagnostic must leave the original exception available to the harness.
if sys.platform == "linux":
    for valid in (True, False):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            failure = RuntimeError("interrupted")
            try:
                with socket_recording(folder, 20, True) as (server, client):
                    (folder/"interrupted.json").write_text("{}")
                    if valid:
                        os.pwrite(client, struct.pack("=q", 42), 0)
                    raise failure
            except RuntimeError as caught:
                assert caught is failure
            else:
                raise AssertionError("interruption suppressed")
            assert (folder/"sockets.bin.gz").exists() == (folder/"requests.bin.gz").exists() == valid

small = ARCHIVE/"small"
for case in (small, ARCHIVE/"1T-0"):
    trace = analyze(case)
    assert trace == json.loads((case/"trace.json").read_text())
    if case == small:
        assert not trace["refusals"] and sum(o["replies"] for o in trace["owners"]) == 1200
    else:
        refused, = trace["refusals"]
        assert (refused["slot"], refused["socket"], refused["owner"]) == (56156, 116, 3)
        assert sum(o["replies"] for o in trace["owners"]) == 63917
        at_stop = trace["owners"][3]["pressure"]
        assert (at_stop["end"], at_stop["end_forwarded"], at_stop["end_unknown"]) == (331, 257, 0)

with tempfile.TemporaryDirectory() as tmp:
    target = Path(tmp)/"run"
    shutil.copytree(small, target)
    for name, layout, start, changes in (
        ("sockets.bin.gz", SOCKET, 8, ((0, -1), (2, 0), (4, 0), (5, 2))),
        ("requests.bin.gz", REQUEST, 0, ((0, 501), (1, 1200), (2, 4), (4, 5), (11, 0)))):
        path = target/name
        original = path.read_bytes()
        data = gzip.decompress(original)
        for offset, value in changes:
            altered = bytearray(data)
            fields = list(layout.unpack_from(altered, start))
            fields[offset] = value
            layout.pack_into(altered, start, *fields)
            path.write_bytes(gzip.compress(altered))
            reject(analyze, target)
        path.write_bytes(gzip.compress(data[:-1]))
        reject(analyze, target)
        path.write_bytes(original)

with redirect_stdout(StringIO()) as text:
    runs = report()
doc = (root/"docs/inbox.md").read_text()
for table in text.getvalue().strip().split("\n\n"):
    assert table in doc
assert len(runs) == 20 and len({r["cold"]["live"]["seed_sha256"] for r in runs}) == 20
assert sum(r["cold"]["checked"] for r in runs) == 320000
assert sum("rejected" in r for r in runs) == 7
assert sum(r["roomy"] and "rejected" in r for r in runs) == 4
for r in runs:
    if "rejected" in r:
        o = r["owner"]
        cut = r["cold"]["interrupted"]
        assert cut["by_owner"][o]["refusals"] == 1
        if "trace" in r:
            pressure_at_stop = r["trace"]["owners"][o]["pressure"]
            assert pressure_at_stop["end_forwarded"] == 257 and pressure_at_stop["end_unknown"] == 0
    else:
        assert r["cold"]["deadlines"]["missed_seconds"] == r["seconds"]

# The SET refused in the large-log control was a first visit. It must
# retain its loaded value and may never enter the uncertain write set.
refused = runs[7]
slot = refused["rejected"]["slot"]
assert refused["rejected"]["operation"] == "SET" and slot == 40121
model = Versions(16000, 160000)
r, lane = divmod(slot, 20)
pos = writes(lane, r) % model.width
key = ((pos*model.stride + 31337*lane) % model.width)*20 + lane
cut = refused["cold"]["interrupted"]
assert key + 99999984000 == 99999988741 and str(key) not in cut["pending"]
assert model.history(key, cut["prefix"], interrupted=True) == (0, 0, 0)
