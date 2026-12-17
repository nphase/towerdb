# SPDX-License-Identifier: BUSL-1.1
"""Check all TTL arrays against measured owner counts and Linux anonymous RSS."""
import argparse
from pathlib import Path

from durable_report import check
from route_capacity import LIMIT, parse, plan


def read(lines):
    rows = []
    for line in lines:
        label, step, *fields = line.split()
        check(label == "EXPIRY", "incorrect driver")
        values = {k: int(v) for k, v in (f.split("=") for f in fields)}
        check(len(fields) == len(values) and set(values) == {
            "owners", "limit", "regions", "bytes", "sparse", "dense",
            "elapsed_ms", "rss_kib", "anon_kib", "swap_kib"}, "bad memory sample")
        rows.append(dict(step=step, **values))
    return rows


def verify(rows, keys, owners, linux=True):
    check([r["step"] for r in rows] == ["start", "built", "rearmed", "empty"], "trial phases")
    layout = plan([keys] * owners, owners)
    regions = layout["expiry_bytes"] // 8
    sparse = ((regions // owners + 4092) // 4093) * owners
    size = layout["expiry_bytes"] + layout["parent_bytes"]
    previous = 0
    for i, row in enumerate(rows):
        check((row["owners"], row["limit"], row["regions"]) == (owners, keys, regions) and
              row["bytes"] == (size if i else 0) and row["sparse"] == (sparse if i >= 2 else 0)
              and row["dense"] == (regions if i == 3 else 0), "geometry or coverage")
        check(previous <= row["elapsed_ms"], "elapsed time")
        if linux:
            check(row["rss_kib"] >= row["anon_kib"] > 0 and not row["swap_kib"], "residency")
            if i:
                check(row["anon_kib"] * 1024 >= size, "missing resident pages")
        previous = row["elapsed_ms"]


def report(rows, scan):
    check(scan["first"] == 0 and scan["count"] == LIMIT and len(rows) == 8, "wrong scan or run count")
    print("| Owners | Regions checked | Array bytes | Sparse rechecks | Built RSS KiB | "
          "Lowest anonymous KiB after build | Swap KiB |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for start, owners in ((0, 4), (4, 64)):
        trial = rows[start:start+4]
        verify(trial, plan(scan["bins"], owners)["peak"], owners)
        built, end = trial[1], trial[3]
        print(f"| {owners} | {end['dense']:,} | {end['bytes']:,} | {end['sparse']:,} | "
              f"{built['rss_kib']:,} | {min(r['anon_kib'] for r in trial[1:]):,} | "
              f"{max(r['swap_kib'] for r in trial):,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counts", type=Path)
    cli.add_argument("measurements", type=Path)
    args = cli.parse_args()
    report(read(args.measurements.read_text().splitlines()), parse(args.counts.read_text()))
