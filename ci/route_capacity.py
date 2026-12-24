# SPDX-License-Identifier: BUSL-1.1
"""Size equal circular-log slices for an initial load of distinct three-page records."""
import argparse
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from capacity_plan import LIMIT, MASK, OWNERS, parent_bytes, parse, plan, set_geometry, slice_pages, trigger


def expiry_report(row, owners, compact=False, dense=False, word=False, percent=75):
    print("| Owners | Region bytes | Extra bytes with expiry budget | Slots and all deadlines, bytes |")
    print("|---:|---:|---:|---:|")
    for n in owners:
        r = plan(row["bins"], n, percent, compact=compact, dense=dense, word=word)
        total = r["slot_bytes"] + r["expiry_bytes"] + r["parent_bytes"]
        print(f"| {n} | {r['expiry_bytes']:,} | {r['parent_bytes']:,} | {total:,} |")


def report(row, owners, percent, compact=False, dense=False, word=False):
    print("| Owners | Smallest | Largest | Over mean limit | Spare keys | Index + expiry bytes | "
          "Pages per owner | Namespace TB |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for n in owners:
        r = plan(row["bins"], n, percent, compact=compact, dense=dense, word=word)
        print(f"| {n} | {min(r['counts']):,} | {r['peak']:,} | {r['overflow']:,} | "
              f"{r['spare']:,} | {r['slot_bytes'] + r['expiry_bytes']:,} | {r['pages']:,} | "
              f"{r['namespace_bytes'] / 10**12:,.6f} |")


def set_report(row, owners, members, percent):
    lines = []
    for n in owners:
        pages = plan(row["bins"], n, percent)["pages"]
        for count in members:
            plain, rotated = [set_geometry(n, count, pages, r) for r in (0, 512)]
            lines.append(f"| {n} | {count} | {n//count} | {pages:,} | {plain['nvme_namespace_pages']:,} | "
                         f"{rotated['nvme_namespace_pages']:,} | {rotated['nvme_namespace_pages']*4096:,} |")
    print("| Owners | Members | Owners per member | Logical pages per owner | Ordinary pages per member | "
          "Rotated pages per member | Rotated bytes per member |")
    print("| ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    print("\n".join(lines))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counts", type=Path)
    parser.add_argument("--owners", type=int, nargs="+")
    parser.add_argument("--set-members", type=int, nargs="+",
                        help="physical pages for each controller count, default 64 owners")
    parser.add_argument("--ring-start-pct", type=int, default=75)
    parser.add_argument("--expiry-index", action="store_true", help="include optional TTL hierarchy")
    widths = parser.add_mutually_exclusive_group()
    widths.add_argument("--compact-index", action="store_true", help="size ten-byte circular-log slots")
    widths.add_argument("--dense-index", action="store_true", help="size nine-byte circular-log slots")
    widths.add_argument("--word-index", action="store_true", help="size eight-byte circular-log slots")
    args = parser.parse_args()
    row = parse(args.counts.read_text())
    owners = args.owners or ([64] if args.set_members or args.word_index else OWNERS)
    if args.word_index:
        try:
            for n in owners:
                plan(row["bins"], n, args.ring_start_pct, word=True)
        except ValueError as exc:
            parser.error(str(exc))
    if args.set_members:
        try:
            set_report(row, owners, args.set_members, args.ring_start_pct)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        report(row, owners, args.ring_start_pct, args.compact_index, args.dense_index, args.word_index)
    if args.expiry_index:
        print()
        expiry_report(row, owners, args.compact_index, args.dense_index, args.word_index, args.ring_start_pct)
