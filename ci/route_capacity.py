# SPDX-License-Identifier: BUSL-1.1
"""Size equal circular-log slices for an initial load of distinct three-page records."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from capacity_plan import LIMIT, MASK, OWNERS, parent_bytes, parse, plan, slice_pages, trigger


def expiry_report(row, owners):
    print("| Owners | Region bytes | Extra bytes with expiry budget | Slots and all deadlines, bytes |")
    print("|---:|---:|---:|---:|")
    for n in owners:
        r = plan(row["bins"], n)
        total = r["slot_bytes"] + r["expiry_bytes"] + r["parent_bytes"]
        print(f"| {n} | {r['expiry_bytes']:,} | {r['parent_bytes']:,} | {total:,} |")


def report(row, owners, percent):
    print("| Owners | Smallest | Largest | Over mean limit | Spare keys | Index + expiry bytes | "
          "Pages per owner | Namespace TB |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for n in owners:
        r = plan(row["bins"], n, percent)
        print(f"| {n} | {min(r['counts']):,} | {r['peak']:,} | {r['overflow']:,} | "
              f"{r['spare']:,} | {r['slot_bytes'] + r['expiry_bytes']:,} | {r['pages']:,} | "
              f"{r['namespace_bytes'] / 10**12:,.6f} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counts", type=Path)
    parser.add_argument("--owners", type=int, nargs="+", default=OWNERS)
    parser.add_argument("--ring-start-pct", type=int, default=75)
    parser.add_argument("--expiry-index", action="store_true", help="include optional TTL hierarchy")
    args = parser.parse_args()
    row = parse(args.counts.read_text())
    report(row, args.owners, args.ring_start_pct)
    if args.expiry_index:
        print()
        expiry_report(row, args.owners)
