# SPDX-License-Identifier: BUSL-1.1
"""Validate guest CPU placement for the live TLS workload and preparation trials."""
import os
import re
from pathlib import Path

from durable_report import check

PREPARATION = ("FG", "GF", "FGGF", "GFFG", "FGGFGFFG")
PRIORITY_PILOTS = ("GTTGTGGT", "TGGTGTTG")
PRIORITY = ("GT", "TG", "GTTG", "TGGT", *PRIORITY_PILOTS)
PINNED = (*PREPARATION, *PRIORITY)
EVEN_PAIRS = ("FGGFGFFG", *PRIORITY_PILOTS)
ORDERS = ("EK", "KE", "EKKE", "KEEK", *PINNED)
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


def masks(rows, *, prepare=False):
    """Keep both timing policies on the same three non-storage cores in F/G."""
    check(all(len(row) == 3 and all(type(n) is int and n >= 0 for n in row) for row in rows),
          "invalid guest topology")
    cores = {cpu: (package, core) for cpu, package, core in rows}
    check(len(rows) == len(cores) and all(cpu in cores for cpu in [*ORIGINAL, *OWNERS, TARGET]),
          "missing or duplicate CPU")
    storage = {cores[cpu] for cpu in [*OWNERS, TARGET]}
    check(len(storage) == 1 + len(OWNERS), "storage threads share cores")
    if prepare:
        cpus = []
        used = storage.copy()
        for cpu in sorted(cores, key=lambda c: (c < min(ORIGINAL), c)):
            if cores[cpu] not in used:
                used.add(cores[cpu])
                cpus.append(cpu)
                if len(cpus) == 3:
                    return {"F": sorted(cpus), "G": sorted(cpus)}
        raise ValueError("need three client cores separate from the owners and target")
    common = [cpu for cpu in ORIGINAL if cores[cpu] not in storage]
    check(len(common) == 1 and any(cores[c] == cores[o] for c in ORIGINAL for o in OWNERS),
          "need exactly one client CPU sharing an owner core")
    spare = [cpu for cpu in cores if cores[cpu] not in storage and cores[cpu] != cores[common[0]]]
    check(spare, "no spare physical core")
    chosen = min(spare, key=lambda c: (c < min(ORIGINAL), c))
    return {"E": ORIGINAL.copy(), "K": sorted([*common, chosen])}


def dedicated(rows):
    """Choose distinct advertised cores on the other kernel."""
    check(all(len(r) == 3 and all(type(x) is int and x >= 0 for x in r) for r in rows)
          and len({r[0] for r in rows}) == len(rows), "invalid client topology")
    cpus = {}
    for cpu, package, core in sorted(rows):
        cpus.setdefault((package, core), cpu)
    check(len(cpus) >= 3, "need three client cores")
    return list(cpus.values())[-3:]


def verify(placement, mode):
    if mode == "T":
        mode = "G"
    expected = masks(placement["topology"], prepare=mode in ("F", "G"))[mode]
    if "client_topology" in placement:
        check(mode in ("F", "G"), "remote placement requires pinned clients")
        expected = dedicated(placement["client_topology"])
    check(placement["owners"] == OWNERS and placement["target"] == TARGET
          and placement["client"] == expected, "different client or storage affinity")
    return expected


def verify_hosts(row, order):
    """Distinguish the original runner, the loopback protocol test and separate hosts."""
    from wire_hosts import same_pair

    remote = "client_topology" in row.get("placement", {})
    if "kernels" not in row:
        check(not remote, "missing kernel evidence")
        return
    pair = row["kernels"]
    check(order in PINNED and isinstance(pair, dict) and pair.keys() == {"server", "client"} and
          remote == (pair["server"] != pair["client"]), "inconsistent live hosts")
    if remote:
        same_pair([row], required=True)
    else:
        check(isinstance(pair["server"], str) and re.fullmatch("[a-f0-9]{64}", pair["server"]),
              "missing loopback identity")
