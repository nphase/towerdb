# SPDX-License-Identifier: BUSL-1.1
"""Reject misrouted pages, omitted barriers and inconsistent probe accounting."""
from copy import deepcopy
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from write_order import analyze, verify, COMMAND, HEADER, FLUSH, PERIOD


def rejects(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("accepted a damaged probe")


def synthetic():
    # The first four W2 commands finish together despite staggered submissions.
    offset = 12345678
    raw = bytearray(HEADER.pack(1, 1, 1000, offset, PERIOD, 4, 8192, 2, 1, 0))
    for owner in range(4):
        t = 0
        for seq in range(1000):
            t = max(t, offset + seq * PERIOD + owner * PERIOD//4)
            for i, block in enumerate((seq, FLUSH, 16384 + seq % 2, FLUSH)):
                end = offset + 2 * PERIOD if i == 2 and not seq else t + 2000
                raw += COMMAND.pack(block, t, end, 1000, (end-t)//1000)
                t = end
    return raw


data = synthetic()
r = analyze(data, 1, 1000)
assert r["stages"]["second"]["late"] == r["stages"]["second"]["tight"] == 4
assert r["stages"]["second"]["initial"] == 4
assert r["stages"]["second"]["seconds"] == [4]
assert r["overlaps"]["four"] == r["overlaps"]["aligned"] == 1
assert r["overlaps"]["start_ns"] == 750000 and r["overlaps"]["end_ns"] == 0
assert r["delay"]["ms"] == 1 and r["pair"]["ms"] == 5
rejects(lambda: analyze(data, 1))
rejects(lambda: analyze(data[:-1], 1, 1000))
rejects(lambda: analyze(data, 16, 1000))
for i, field, value in ((0, 0, 1), (1, 0, 0), (2, 0, 16385), (3, 0, 1), (0, 1, 1),
                        (1, 1, 12345679), (2, 2, 0), (0, 3, 0), (0, 4, 0), (2, 4, 1)):
    buf = bytearray(data)
    start = HEADER.size + i*COMMAND.size
    fields = list(COMMAND.unpack_from(buf, start))
    fields[field] = value
    COMMAND.pack_into(buf, start, *fields)
    rejects(lambda: analyze(buf, 1, 1000))

archive = root / "docs/results/gce-write-order.jsonl"
if archive.is_file():
    rows = [json.loads(line) for line in archive.read_text().splitlines()]
    verify(rows)
    rejects(lambda: verify(rows[:-1]))
    rejects(lambda: verify(rows[::-1]))
    for field in ("late", "p99", "initial", "tight", "maximum", "seconds"):
        broken = deepcopy(rows)
        broken[0]["stages"]["first"][field] = [] if field == "seconds" else -1
        rejects(lambda: verify(broken))
    for field in ("sha256", "start", "end"):
        broken = deepcopy(rows)
        broken[1][field] = broken[0][field]
        rejects(lambda: verify(broken))
