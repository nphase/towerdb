# SPDX-License-Identifier: BUSL-1.1
"""Controller-local identifiers, nested polling intervals and blocking file flushes."""
from copy import deepcopy
import json
from pathlib import Path
import struct
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from set_read_report import ARCHIVE, Flushes, cases, collect, index, link, receipt, report, validate


def reject(f, *args, **kwargs):
    try:
        f(*args, **kwargs)
    except ValueError:
        return
    raise AssertionError("invalid recording accepted")


def commands():
    def recording(*records):
        return struct.pack("<4Q", 2, len(records), sum(bool(r[-1]) for r in records), 0) + b"".join(
            struct.pack("<6Q", *r) for r in records)

    # The two controllers use the same queue, CID, sector and length at
    # the same time. Controller zero then reuses its own CID.
    first = (1, 7, 11, 3, 40, 51)
    second = (17, 7, 11, 3, 41, 70)
    reuse = (1, 7, 11, 3, 81, 89)
    raw = recording(first, second, reuse)
    queues, _, _ = index(raw, False, set_pages=100)
    reject(index, raw, False)
    reject(index, recording(first, (1, 7, 11, 3, 50, 60)), False, set_pages=100)
    reject(index, recording((*first[:-1], 0), reuse), False, set_pages=100)
    reject(index, recording(first, (16, 7, 11, 3, 42, 50)), False, set_pages=100)
    reject(index, recording(first, (65, 7, 11, 3, 49, 69)), False, set_pages=100)
    reject(index, raw, False, set_pages=13)
    x = [0]*33
    x[2], x[6], x[7], x[8], x[11] = 1, 10, 25, 80, 90
    x[25:] = [1, 7, 11, 3, 20, 75, 0, 3]
    history = [26, 42, 55]
    seen = set()
    assert link(x, queues, history, seen) == ((20, 40, 51, 55, 75, 80), False, 1, 1)
    reject(link, x, queues, history, seen)
    x[4] = 1
    # Target finished within the poll that delivered the callback.
    assert link(x, queues, history, seen) == ((20, 41, 70, 70, 75, 80), False, 1, 0)
    reject(link, x, queues, [26, 42, 76], set())
    x[4] = 2
    reject(link, x, queues, history, set())
    x[4], x[27] = 1, 12
    reject(link, x, queues, history, set())


def overlap():
    def raw(second):
        return struct.pack("<2Q12Q", 1, 2, 1, 8, 1, 5, 12, 13, 17, 8, second, 17, 21, 23)

    reject(Flushes, raw(12))
    reject(Flushes, raw(15)[:-8])
    flushes = Flushes(raw(15))
    flushes.account(0, 10, 15, 20, 18)
    assert (flushes.outbound, flushes.target, flushes.other, flushes.at_deadline) == (2, 3, 3, 1)
    assert flushes.other_deadline == flushes.crossings == 1
    flushes.account(1, 12, 16, 17, 17)
    assert flushes.any == flushes.cross == 1 and flushes.crossings == 2
    assert flushes.result()["per_owner"] == [1, 1, 0, 0]


def archive():
    rows = []
    for name in ("pilot", "base", "sync", "cores"):
        series = cases(name == "pilot", name == "sync", name == "cores")
        rows.extend(report(ARCHIVE/name, series))
    assert len(rows) == 28 and sum(r["checked"] for r in rows) == 448000
    assert sum(sum(r["reads"]) for r in rows[2:20] if r["recording"] in ("timed", "sync")) == 161973
    c = cases(fsync=True)[0]
    folder = ARCHIVE/"sync"/c.name
    plan, row, _ = receipt(folder)
    trial = json.loads((folder/"verified.json").read_text())
    saved = json.loads((folder/"path.json").read_text())
    assert saved == collect(folder, c, plan, trial)
    for part, k in (("flushes", "foreign"), ("crossing", "target")):
        d = deepcopy(saved)
        d[part][k] += 24000
        reject(validate, folder, c, plan, row, trial, d)


if __name__ == "__main__":
    commands()
    overlap()
    archive()
