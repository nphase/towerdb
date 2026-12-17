# SPDX-License-Identifier: BUSL-1.1
"""Size equal circular-log slices for an initial load of distinct three-page records."""
import argparse
import json
from pathlib import Path

from durable_report import check

LIMIT = 100_000_000_000
MASK = (1 << 64) - 1
OWNERS = (1, 2, 4, 8, 16, 24, 32, 48, 63, 64)


def parse(text):
    row = json.loads(text)
    fields = {"first", "count", "workers", "id_sum", "hash_sum"}
    check(isinstance(row, dict) and set(row) == fields | {"bins"} and
          all(type(row[k]) is int for k in fields), "invalid routing counters")
    first, count = row["first"], row["count"]
    check(first >= 0 and count > 0 and first + count <= LIMIT and
          1 <= row["workers"] <= min(count, 128), "invalid ID range")
    bins = row["bins"]
    check(isinstance(bins, list) and len(bins) == 65536 and
          all(type(n) is int and n >= 0 for n in bins) and sum(bins) == count,
          "incomplete partition counts")
    check(row["id_sum"] == (count * (2 * first + count - 1) // 2) & MASK and
          0 <= row["hash_sum"] <= MASK, "invalid checksums")
    return row


def trigger(pages, percent):
    # Engine::ring_start operates on data_limit(), after the two descriptor
    # pages, the two-page wrap allowance and three pages for relocation.
    span = pages - 2
    limit = span - 5
    reserve = 1 + min(9, span // 100)
    return min((limit * percent + 99) // 100, limit - reserve - 2)


def slice_pages(keys, percent):
    check(1 <= keys <= LIMIT and 75 <= percent <= 95, "invalid ring plan")
    lo, hi = 32, (1 << 39) + 1
    live = 3 * keys
    check(trigger(hi, percent) > live, "owner exceeds location range")
    while lo < hi:
        mid = (lo + hi) // 2
        if trigger(mid, percent) > live:
            hi = mid
        else:
            lo = mid + 1
    return lo


def parent_bytes(regions):
    # ExpiryBounds::build allocates 64-way minima up to one root.
    total = 0
    while regions > 1:
        regions = (regions + 63) // 64
        total += 8 * regions
    return total


def plan(bins, owners, percent=75):
    check(1 <= owners <= 64, "invalid owners")
    counts = [sum(bins[i::owners]) for i in range(owners)]
    peak = max(counts)
    mean_limit = (sum(counts) + owners - 1) // owners
    slots = peak + (peak + 3) // 4
    pages = slice_pages(peak, percent)
    return dict(counts=counts, peak=peak, mean_limit=mean_limit,
                overflow=sum(max(0, n - mean_limit) for n in counts),
                spare=peak * owners - sum(counts), pages=pages,
                namespace_bytes=owners * pages * 4096,
                slot_bytes=12 * slots * owners,
                expiry_bytes=8 * ((slots + 255) // 256) * owners,
                parent_bytes=parent_bytes((slots + 255) // 256) * owners)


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
