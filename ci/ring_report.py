# SPDX-License-Identifier: BUSL-1.1
"""Validate the circular log density sweep and account for every written page."""
import argparse
from pathlib import Path
from durable_report import check

FILLS = (42, 56, 70, 75, 80, 84, 90, 95)
OFFERED = (30110, 29986, 30292, 30074)
FIELDS = set("initial final gap end_gap refused scanned moved retired wraps skipped released "
             "fill number ops updates ttl expired span low peak copies generation verified "
             "logical host pages_read elapsed_ns".split())
MIXED_FILLS = (84, 95, 90, 93, 97, 99)
WIDTHS = ((9910, 9923, 10277), (9877, 10031, 10078),
          (9907, 10115, 10270), (9907, 9893, 10274))


def report(log, *, mixed=False):
    rows = []
    fields = FIELDS | set("pack saved small medium large extents".split()) if mixed else FIELDS
    positions = mixed and "first_refusal=" in log
    if positions:
        fields.update(("first_refusal", "last_refusal"))
    initial_pages = 4111 if mixed else 6144
    cases = [(fill, None) for fill in FILLS]
    if mixed:
        cases = [(fill, pack) for j, fill in enumerate(MIXED_FILLS)
                 for pack in (j % 2, 1 - j % 2)]
    for line in log.splitlines():
        if line.startswith("MIXED " if mixed else "RING "):
            parts = line.split()[1:]
            r = {k: int(v) for k, v in (p.split("=") for p in parts)}
            check(r.keys() == fields and len(parts) == len(r) and min(r.values()) >= 0,
                  "window fields")
            rows.append(r)
    check(len(rows) == len(cases) * len(OFFERED), "incomplete sweep")
    if mixed:
        print("| Initial fill | Packing | Accepted | Refused | TTL writes | Expired | "
              "Merges | Pages moved | Wraps | Engine GB | WA |")
        print("|---|---|" + "---:|" * 9)
    else:
        print("| Initial live fill | Peak used | Accepted | Refused | TTL writes | Reclaimed TTLs | "
              "GC commits | Wraps | Engine GB | WA |")
        print("|---|" + "---:|" * 9)
    for i, (fill, pack) in enumerate(cases):
        group = rows[i * len(OFFERED):(i + 1) * len(OFFERED)]
        generation, initial, gap = (2049 if mixed else 2), initial_pages, 0
        for n, r in enumerate(group):
            check(r["fill"] == fill and r["number"] == n + 1 and
                  r["updates"] + r["refused"] == OFFERED[n] and r["ops"] == 200000 and
                  r["verified"] == 2048 and r["elapsed_ns"] > 0 and r["pages_read"] > 0, "workload")
            span = (initial_pages * 100 + fill - 1) // fill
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
            commits = r["generation"] - generation
            sweeps = commits - r["updates"] - r["copies"]
            appended = r["final"] + r["retired"] + r["released"] - initial - r["skipped"]
            foreground = 3 * r["updates"]
            if mixed:
                a, b, c = r["small"], r["medium"], r["large"]
                foreground = a + 2*b + 3*c
                logical = 1052*a + 4180*b + 8468*c
                if positions:
                    first, last = r["first_refusal"], r["last_refusal"]
                    check((not r["refused"] and first == last == 0) or
                          (1 <= first <= last <= r["ops"] and 0 < r["refused"] <= last-first+1 and
                           (r["refused"] == 1) == (first == last)), "refusal positions")
                check(all(x <= y for x, y in zip((a, b, c), WIDTHS[n])) and
                      a + b + c == r["updates"] and r["pack"] == pack and
                      bool(r["saved"]) == bool(pack) and r["moved"] + r["saved"] <= r["retired"]
                      and 0 < r["extents"] <= r["final"] - r["end_gap"], "packing or size mix")
                # Tombstones have 8-, 64- or 256-byte keys. Only sweeps
                # write them. Expiration at the head costs no extra page.
                ttl_bytes = r["logical"] - logical
                check(28*sweeps <= ttl_bytes <= 276*r["expired"] and
                      bool(sweeps) == bool(ttl_bytes), "expiry bytes")
                tombs = r["expired"]
            else:
                tombs, extra = divmod(r["logical"] - r["updates"] * 8468, 276)
                check(not extra and bool(sweeps) == bool(tombs), "expiry bytes")
            tomb_pages = appended - foreground - r["moved"]
            check(0 <= sweeps <= tomb_pages <= tombs <= r["expired"] and
                  bool(sweeps) == bool(tomb_pages) and r["ttl"] <= r["updates"] and
                  (appended + commits) * 4096 == r["host"], "page balance")
            initial, gap, generation = r["final"], r["end_gap"], r["generation"]

        def total(k):
            return sum(r[k] for r in group)

        if mixed:
            print(f"| {fill}% | {'on' if pack else 'off'} | {total('updates'):,} | "
                  f"{total('refused'):,} | {total('ttl'):,} | {total('expired'):,} | "
                  f"{total('saved'):,} | {total('moved'):,} | {total('wraps'):,} | "
                  f"{total('host')/1e9:.2f} | {total('host')/total('logical'):.2f}× |")
            continue
        peak = max(r["peak"] / r["span"] for r in group)
        print(f"| {fill}% | {peak:.2%} | {total('updates'):,} | {total('refused'):,} | "
              f"{total('ttl'):,} | {total('expired'):,} | {total('copies'):,} | "
              f"{total('wraps'):,} | {total('host') / 1e9:.2f} | "
              f"{total('host') / total('logical'):.2f}× |")
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--mixed", action="store_true")
    args = parser.parse_args()
    report(args.log.read_text(), mixed=args.mixed)
