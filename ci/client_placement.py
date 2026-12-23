# SPDX-License-Identifier: BUSL-1.1
"""Compare a client sharing an owner core with a client on separate guest cores."""
import os
from pathlib import Path

from durable_report import check

ORDERS = ("EK", "KE", "EKKE", "KEEK")
ORIGINAL = [10, 11]
OWNERS = [2, 4, 6, 8]
TARGET = 1


def topology():
    root = Path("/sys/devices/system/cpu")
    rows = []
    for cpu in sorted(os.sched_getaffinity(0)):
        folder = root / f"cpu{cpu}" / "topology"
        rows.append([cpu, int((folder/"physical_package_id").read_text()), int((folder/"core_id").read_text())])
    return rows


def masks(rows):
    """Keep one worker CPU unchanged. Prefer a spare in the same logical CPU range."""
    check(all(len(row) == 3 and all(type(n) is int and n >= 0 for n in row) for row in rows),
          "invalid guest topology")
    cores = {cpu: (package, core) for cpu, package, core in rows}
    check(len(rows) == len(cores) and all(cpu in cores for cpu in [*ORIGINAL, *OWNERS, TARGET]),
          "missing or duplicate CPU")
    storage = {cores[cpu] for cpu in [*OWNERS, TARGET]}
    check(len(storage) == 1 + len(OWNERS), "storage threads share cores")
    common = [cpu for cpu in ORIGINAL if cores[cpu] not in storage]
    check(len(common) == 1 and any(cores[c] == cores[o] for c in ORIGINAL for o in OWNERS),
          "need exactly one client CPU sharing an owner core")
    spare = [cpu for cpu in cores if cores[cpu] not in storage and cores[cpu] != cores[common[0]]]
    check(spare, "no spare physical core")
    chosen = min(spare, key=lambda c: (c < min(ORIGINAL), c))
    return {"E": ORIGINAL.copy(), "K": sorted([*common, chosen])}


def verify(placement, mode):
    expected = masks(placement["topology"])[mode]
    check(placement["owners"] == OWNERS and placement["target"] == TARGET
          and placement["client"] == expected, "different client or storage affinity")
    return expected
