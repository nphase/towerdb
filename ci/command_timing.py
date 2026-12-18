# SPDX-License-Identifier: BUSL-1.1
"""Report storage commands and reactor intervals completed in whole clock seconds."""
import argparse
import json
from pathlib import Path

from cleaning_report import earliest_cleaning, validate
from durable_report import check
from owner_watch import NS


def totals(row, stop):
    # The first bin starts at the next clock boundary, so an arbitrary
    # 20-second interval generally contains only 19 full bins.
    start = -row["start_ns"] % NS
    n = (stop - start) // NS
    check(n > 0 and all(n <= len(bins) for bins in row["owner_timing"]), "missing clock seconds")
    return n, [sum(values) for values in zip(*(s for bins in row["owner_timing"] for s in bins[:n]))]


def report(rows):
    check(rows and len({r["case"] for r in rows}) == len(rows), "missing or repeated timing run")
    print("| Keys | Trigger | GET p99 ms | Late GETs | Refused | Cleanups | Whole seconds | "
          "Phases ≥250 µs A / I / P / S |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        validate(row)
        check("owner_timing" in row and row["end"]["reclaim_pause_us"] == 0, "timing protocol")
        check(all(any(s[i] for s in bins) for bins in row["owner_timing"] for i in (0, 4, 8)),
              "missing owner command class")
        if row["end"]["ring_start_pct"] == 95:
            check(earliest_cleaning(row) is None, "control could reach its trigger")
        n, counts = totals(row, row["plan"]["seconds"] * NS)
        phases = " / ".join(f"{v:,}" for v in counts[12:16])
        print(f'| {row["plan"]["keys"]:,} | {row["end"]["ring_start_pct"]}% | '
              f'{row["GET"]["p99_ns"]/1e6:.3f} | {sum(w["late"] for w in row["windows"]):,} | '
              f'{row["CAPACITY"]["refused"]:,} | {row["end"]["checkpoints"]:,} | {n} | {phases} |')
    print()
    print("| Keys | Trigger | Interval | Operation | Commands | ≥250 µs | ≥250 µs with a long gap | "
          "≥250 µs without a long gap | ≥5 ms |")
    print("|---:|---:|---|---|---:|---:|---:|---:|---:|")
    for row in rows:
        p = row["plan"]
        intervals = [("Full", p["seconds"])]
        if p["seconds"] > 20:
            bound = earliest_cleaning(row)
            check(bound is None or bound >= 20*NS, "cleaner could run in the early interval")
            intervals.insert(0, ("First 20 s", 20))
        for label, seconds in intervals:
            _, counts = totals(row, seconds*NS)
            for i, op in enumerate(("Read", "Write", "Flush")):
                all_ops, late, gap, slow = counts[4*i:4*i+4]
                print(f'| {p["keys"]:,} | {row["end"]["ring_start_pct"]}% | {label} | {op} | '
                      f'{all_ops:,} | {late:,} | {gap:,} | {late-gap:,} | {slow:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    args = cli.parse_args()
    report([json.loads(line) for line in args.data.read_text().splitlines()])
