# SPDX-License-Identifier: BUSL-1.1
"""Validate the paired 50% and 80% fill endurance runs."""
from pathlib import Path
import sys
from durable_report import check


def report(log):
    rows = []
    fields = set("fill number ops updates ttl expired span low peak copies generation verified "
                 "logical host pages_read elapsed_ns".split())
    for line in log.splitlines():
        if not line.startswith("WINDOW "):
            continue
        data = line.split()[1:]
        row = dict(item.split("=") for item in data)
        check(row.keys() == fields and len(row) == len(data), "wrong window fields")
        rows.append({k: int(v) for k, v in row.items()})
    check(len(rows) == 20, "incomplete run")
    print("| Initial fill | Max fill | Updates | TTL writes | Reclaimed | Bank switches | "
          "Engine GB | Overall WA | WA windows 2–10 |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for fill, group in [(50, rows[:10]), (80, rows[10:])]:
        previous = 2  # initialization and initial load
        for n, row in enumerate(group):
            check(row["number"] == n + 1 and row["fill"] == fill, "order")
            check(row["ops"] == 500000 and row["verified"] == 2048 and row["elapsed_ns"] > 0,
                  "window size")
            check(row["span"] * fill == 614400 and 0 < row["low"] <= row["peak"] < row["span"],
                  "occupancy")
            check(0 < row["expired"] and 0 < row["ttl"] < row["updates"] < row["ops"], "workload")
            check(row["updates"] == rows[n]["updates"] and row["ttl"] == rows[n]["ttl"],
                  "different seeds")
            check(row["copies"] > 0 and row["generation"] - previous >= row["updates"] + row["copies"],
                  "publication progress")
            previous = row["generation"]
            check(row["logical"] >= 8468 * row["updates"] and row["host"] > row["logical"]
                  and row["host"] % 4096 == 0 and row["pages_read"] > 0, "write amplification")
        def total(k):
            return sum(r[k] for r in group)
        peak = max(r["peak"] / r["span"] for r in group)
        ratios = [r["host"] / r["logical"] for r in group[1:]]
        print(f"| {fill}% | {peak:.2%} | {total('updates'):,} | {total('ttl'):,} | "
              f"{total('expired'):,} | {total('copies'):,} | {total('host')/1e9:.2f} | "
              f"{total('host')/total('logical'):.2f}× | {min(ratios):.2f}–{max(ratios):.2f}× |")


if __name__ == "__main__":
    report(Path(sys.argv[1]).read_text())
