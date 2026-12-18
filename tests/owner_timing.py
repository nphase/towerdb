# SPDX-License-Identifier: BUSL-1.1
"""Test complete monotonic seconds, wrapping, owner offsets and slow-event reconciliation."""
import os
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from owner_watch import HISTORY, NS, STRIDE, SECOND, read_timing, validate_timing


def reject(action, *args):
    try:
        action(*args)
    except ValueError:
        return
    raise AssertionError("invalid timeline accepted")


def put(owner, tick, *values):
    offset = 2*STRIDE + (HISTORY * owner + tick % HISTORY) * SECOND.size
    os.pwrite(fd, SECOND.pack(tick, *values, *([0]*(17-len(values)))), offset)


# First full second is 511. The two complete seconds span the wrap at 512.
origin, duration = 510*NS + NS//4, 3*NS
edge = 3*NS//4
empty = dict(owner=0, first=-NS, last=duration, marks=3000, phases=[], io=[])
other = dict(empty, owner=1)
records = [empty, other]
other["io"] = [["R", edge - 5_000_000, edge, 0, edge, 5_000_000],
               ["W", edge + 2*NS - 5_000_000, edge + 2*NS, 0, edge + 2*NS, 5_000_000]]
other["phases"] = [["P", edge+NS, edge+NS+5_000_000, 10]]
with tempfile.TemporaryFile() as f:
    fd = f.fileno()
    os.ftruncate(fd, 2*(STRIDE + HISTORY*SECOND.size))
    put(0, 0, 900)  # Previous occupant of second 512.
    put(0, 511, 20, 1)
    put(1, 510, 100)  # Partial seconds must be excluded.
    put(1, 511, 10, 4, 2, 1)
    put(1, 512, *([0]*8), 3, 1, 1, 0, 0, 0, 2, 0, 1)
    put(1, 513, 400)
    series = read_timing(fd, 2, origin, duration, records)
    assert series[0] == [[20, 1]+[0]*15, [0]*17]
    assert series[1][0] == [10, 4, 2, 1]+[0]*13
    assert series[1][1] == [0]*8 + [3, 1, 1, 0, 0, 0, 2, 0, 1]
    for b, index, wrong in [(0, 0, 2), (0, 2, 5), (0, 2, 0), (0, 3, 0), (0, 7, -1), (1, 14, 0),
                             (1, 14, 4002), (1, 16, 0)]:
        row = series[1][b]
        prior, row[index] = row[index], wrong
        reject(validate_timing, series, records, origin, duration)
        row[index] = prior
    reject(read_timing, fd, 2, origin, NS, records)
    empty["last"] = edge + HISTORY*NS
    reject(read_timing, fd, 2, origin, duration, records)
    empty["last"] = duration
    put(0, 511 + HISTORY, 10)
    reject(read_timing, fd, 2, origin, duration, records)
    reject(read_timing, fd, 1, origin, duration, records[:1])
