# SPDX-License-Identifier: BUSL-1.1
"""Validate the circular log density sweep and account for every written page."""
from pathlib import Path
import sys
from durable_report import check

FILLS = (42, 56, 70, 75, 80, 84, 90, 95)
OFFERED = (30110, 29986, 30292, 30074)
FIELDS = set("initial final gap end_gap refused scanned moved retired wraps skipped released "
             "fill number ops updates ttl expired span low peak copies generation verified "
             "logical host pages_read elapsed_ns".split())


def report(log):
    rows = []
    for line in log.splitlines():
        if line.startswith("RING "):
            parts = line.split()[1:]
            r = {k: int(v) for k, v in (p.split("=") for p in parts)}
            check(r.keys() == FIELDS and len(parts) == len(r) and min(r.values()) >= 0,
                  "window fields")
            rows.append(r)
    check(len(rows) == len(FILLS) * len(OFFERED), "incomplete sweep")
    print("| Initial live fill | Peak used | Accepted | Refused | TTL writes | Reclaimed TTLs | "
          "GC commits | Wraps | Engine GB | WA |")
    print("|---|" + "---:|" * 9)
    for i, fill in enumerate(FILLS):
        group = rows[i * len(OFFERED):(i + 1) * len(OFFERED)]
        generation, initial, gap = 2, 6144, 0
        for n, r in enumerate(group):
            check(r["fill"] == fill and r["number"] == n + 1 and
                  r["updates"] + r["refused"] == OFFERED[n] and r["ops"] == 200000 and
                  r["verified"] == 2048 and r["elapsed_ns"] > 0 and r["pages_read"] > 0, "workload")
            span = (614400 + fill - 1) // fill
            check(r["span"] == span and r["initial"] == initial and r["gap"] == gap and
                  0 < r["low"] <= min(initial, r["final"]) <= max(initial, r["final"]) <=
                  r["peak"] <= span - 3 and r["final"] - r["end_gap"] <= span - 5, "occupancy")
            check(r["wraps"] > 0 and r["skipped"] <= 2 * r["wraps"] and
                  gap + r["skipped"] == r["released"] + r["end_gap"] and
                  r["end_gap"] <= 2, "wrap balance")
            check(0 < r["copies"] <= r["scanned"] <= 4 * r["copies"] and
                  r["scanned"] <= r["retired"] <= 3 * r["scanned"] and
                  0 < r["moved"] <= r["retired"], "reclamation budget")
            # TTL sweeps write tombstones. An expired record which meets
            # the FIFO head first can simply be dropped from the new arc.
            tombs, extra = divmod(r["logical"] - r["updates"] * 8468, 276)
            commits = r["generation"] - generation
            sweeps = commits - r["updates"] - r["copies"]
            check(not extra and 0 <= sweeps <= tombs <= r["expired"] and
                  r["ttl"] <= r["updates"], "expiry or publication")
            appended = r["final"] + r["retired"] + r["released"] - initial - r["skipped"]
            tomb_pages = appended - 3 * r["updates"] - r["moved"]
            check(sweeps <= tomb_pages <= tombs and bool(sweeps) == bool(tombs) and
                  (appended + commits) * 4096 == r["host"], "page balance")
            initial, gap, generation = r["final"], r["end_gap"], r["generation"]

        def total(k):
            return sum(r[k] for r in group)

        peak = max(r["peak"] / r["span"] for r in group)
        print(f"| {fill}% | {peak:.2%} | {total('updates'):,} | {total('refused'):,} | "
              f"{total('ttl'):,} | {total('expired'):,} | {total('copies'):,} | "
              f"{total('wraps'):,} | {total('host') / 1e9:.2f} | "
              f"{total('host') / total('logical'):.2f}× |")


if __name__ == "__main__":
    report(Path(sys.argv[1]).read_text())
