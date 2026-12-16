# SPDX-License-Identifier: BUSL-1.1
"""Check an A/B/B/A read_bench comparison on one unchanged latency fixture."""
import argparse
from pathlib import Path
import re

FIELDS = {"keys", "value_bytes", "samples", "generation", "pages_read",
          "p50_ns", "p99_ns", "p999_ns", "max_ns", "over_budget"}


def parse(text):
    rows = []
    records = []
    for line in text.splitlines():
        if not line.startswith("READ "):
            continue
        if not re.fullmatch(r"READ backend=(pcie|direct)( [a-z0-9_]+=[0-9]+)+", line):
            raise ValueError("invalid READ record")
        _, backend, *items = line.split()
        row = {k: int(v) for k, v in (x.split("=") for x in items)}
        if row.keys() != FIELDS or len(items) != len(FIELDS):
            raise ValueError("missing or duplicate measurement")
        row["backend"] = backend.split("=")[1]
        rows.append(row)
        records.append(line)

    modes = [row["backend"] for row in rows]
    if modes not in (["pcie", "direct", "direct", "pcie"], ["direct", "pcie", "pcie", "direct"]):
        raise ValueError("expected two pairs in reverse order")
    for field in ("keys", "value_bytes", "samples", "generation", "pages_read"):
        if not rows[0][field] or len({r[field] for r in rows}) != 1:
            raise ValueError("unmatched " + field)
    for r in rows:
        if not r["p50_ns"] <= r["p99_ns"] <= r["p999_ns"] <= r["max_ns"]:
            raise ValueError("inconsistent latency")
        if r["over_budget"] > r["samples"] or r["pages_read"] < r["samples"]:
            raise ValueError("invalid counts")
        if r["value_bytes"] == 8192 and r["pages_read"] != r["samples"] * 3:
            raise ValueError("expected one three-page transfer per 8 KiB GET")
    return rows, records


def report(rows):
    print("| Run | Backend | P50 (µs) | P99 (µs) | P99.9 (µs) | Max (µs) | GETs ≥250 µs |")
    print("|---:|---|---:|---:|---:|---:|---:|")
    for i, row in enumerate(rows, 1):
        times = [f'{row[k] / 1000:.1f}' for k in ("p50_ns", "p99_ns", "p999_ns", "max_ns")]
        print(f'| {i} | {row["backend"]} | ' + " | ".join(times) + f' | {row["over_budget"]:,} |')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--save", type=Path, help="export verified read measurements")
    args = parser.parse_args()
    rows, records = parse(args.log.read_text())
    report(rows)
    if args.save:
        with args.save.open("x") as output:
            output.write("\n".join(records) + "\n")
