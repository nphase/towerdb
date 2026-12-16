# SPDX-License-Identifier: BUSL-1.1
"""Validate the paired GET trials. Export only recognized measurement fields."""
import argparse
from pathlib import Path
import re

from durable_report import COUNTERS, HELPER, check

POLL = {"default": 0, "profile": 0, "short": 500, "long": 5000, "poll": 5000}
LARGE = [(name, 8192) for name in ("previous", *POLL)]
ORDER = LARGE + [("profile", 128), ("long", 128)]
PARTS = ("queue", "storage", "execution", "batch", "pickup")
PROFILE = {"get_samples", "get_slow_count", "get_storage_over_budget"} | {
    f"get_{stage}_{stat}" for stage in (*PARTS, "total")
    for stat in ("sum_ns", "slow_sum_ns", "p50_ns", "p99_ns", "p999_ns")}
COMMON = COUNTERS | HELPER | {"server_millicpu"}
FLAGS = {"poll_us", "profile_get"}
LATENCY = {"samples", "dispatch_p99_ns", "rtt_p99_ns", "p50_ns", "p99_ns",
           "p999_ns", "p9999_ns", "max_ns"}
SUMS = {"dispatch_ns", "rtt_ns", "elapsed_ns"}


def validate(name, size, row):
    enabled = name in ("profile", "short", "long")
    required = COMMON | {"GET", "SET", "GET_SUM", "SET_SUM", "workload"}
    if name != "previous":
        required |= FLAGS
    if enabled:
        required |= PROFILE
    check(row.keys() == required, f"wrong fields for {name} {size} {required ^ row.keys()}")
    check(row["keys"] == 4096 and row["overlap_reads"] == 1, "wrong fixture")
    check(row["cache_mib"] == row["checkpoints"] == row["rejected_commands"] == 0,
          "unexpected cache, checkpoint or rejected operation")
    check(row["pages_read"] == 36000 * (3 if size == 8192 else 1) + 8, "wrong read count")
    if size == 8192:
        check(row["pages_written"] == 3 * (4096 + 5370) + row["commit_generations"],
              "unexpected data or publication write count")
    check(row["gets_during_commit"] <= 30630, "invalid overlapped GET count")
    check(row["server_millicpu"] > 0, "no CPU sample")
    for op, count in (("GET", 30630), ("SET", 5370)):
        totals = row[op + "_SUM"]
        check(row[op]["samples"] == count, "sample count")
        check(totals["dispatch_ns"] + totals["rtt_ns"] == totals["elapsed_ns"], "client totals")
    if name != "previous":
        check(row["poll_us"] == POLL[name] and row["profile_get"] == enabled, "settings")
    if enabled:
        check(row["get_samples"] == row["GET"]["samples"], "mismatched GETs")
        check(row["get_storage_over_budget"] <= row["get_slow_count"] <= row["get_samples"],
              "slow counts")
        for stage in (*PARTS, "total"):
            prefix = f"get_{stage}_"
            check(row[prefix + "slow_sum_ns"] <= row[prefix + "sum_ns"], "invalid slow sum")
            check(row[prefix + "p50_ns"] <= row[prefix + "p99_ns"] <= row[prefix + "p999_ns"],
                  "non-monotonic percentiles")
        for suffix in ("sum_ns", "slow_sum_ns"):
            check(row["get_total_" + suffix] == sum(row[f"get_{p}_{suffix}"] for p in PARTS),
                  "stage totals")
        check(row["get_total_slow_sum_ns"] >= 250000 * row["get_slow_count"], "slow time")
        check(row["get_total_slow_sum_ns"] <= row["get_total_sum_ns"] <= row["GET_SUM"]["rtt_ns"],
              "server time exceeds RTT")


def parse(text):
    cases, lines = {}, []
    row = None
    for line in text.splitlines():
        if line.startswith("CASE "):
            _, name, n, size = line.split()
            key = name, int(size), int(n)
            check(key not in cases, "duplicate case")
            row = cases[key] = {}
            lines.append(line)
            continue
        if row is None:
            continue
        if line == f"keys=4096 value_bytes={size} clients=4 rate=3000 seconds=12":
            field, value = "workload", True
        elif re.fullmatch(r"(GET|SET)(_SUM)?( [a-z0-9_]+=[0-9]+)+", line):
            field, *items = line.split()
            value = {k: int(v) for k, v in (x.split("=") for x in items)}
            check(len(items) == len(value) and
                  value.keys() == (SUMS if field.endswith("_SUM") else LATENCY), "latency row")
        elif re.fullmatch(r"[a-z0-9_]+:[0-9]+", line):
            field, v = line.split(":")
            if field not in COMMON | FLAGS | PROFILE:
                continue
            value = int(v)
        else:
            continue
        check(field not in row, f"duplicate {field}")
        row[field] = value
        lines.append(line)
    expected = [(k, s, 1) for k, s in ORDER] + [(k, s, 2) for k, s in reversed(ORDER)]
    check(list(cases) == expected, "missing or out-of-order cases")
    for (name, size, _), row in cases.items():
        validate(name, size, row)
    return cases, lines


def report(cases):
    print("| Value (B) | Server | GET P99 (µs) | SET P99 (µs) | Server vCPU |")
    print("|---:|---|---:|---:|---:|")
    for name, size in ORDER:
        rows = [cases[name, size, n] for n in (1, 2)]
        values = [" / ".join(f'{r[op]["p99_ns"] / 1000:.1f}' for r in rows) for op in ("GET", "SET")]
        values.append(" / ".join(f'{r["server_millicpu"] / 1000:.2f}' for r in rows))
        print(f"| {size} | {name} | " + " | ".join(values) + " |")

    print("\n| Value (B) | Server | Transfer P99 (µs) | Server P99 (µs) | "
          "Transfers ≥250 µs | Slow GETs | Transfer share of slow time | Mean RTT outside span (µs) |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    slow_rows = []
    for name, size in ORDER:
        rows = [cases[name, size, n] for n in (1, 2)]
        if "get_samples" not in rows[0]:
            continue

        def total(field):
            return sum(r[field] for r in rows)

        values = [" / ".join(f'{r[field] / 1000:.1f}' for r in rows)
                  for field in ("get_storage_p99_ns", "get_total_p99_ns")]
        slow = total("get_slow_count")
        share = total("get_storage_slow_sum_ns") / total("get_total_slow_sum_ns") if slow else 0
        if slow:
            means = [f'{total(f"get_{stage}_slow_sum_ns") / slow / 1000:.1f}'
                     for stage in (*PARTS, "total")]
            slow_rows.append(f"| {size} | {name} | " + " | ".join(means) + " |")
        rtt = sum(r["GET_SUM"]["rtt_ns"] for r in rows)
        residual = (rtt - total("get_total_sum_ns")) / total("get_samples")
        values += [str(total("get_storage_over_budget")), str(total("get_slow_count")),
                   f"{share:.1%}", f"{residual / 1000:.1f}"]
        print(f"| {size} | {name} | " + " | ".join(values) + " |")

    print("\n| Value (B) | Server | Queue | Transfer | Execution | Batch | Pickup | Total |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    print(*slow_rows, sep="\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--save", type=Path, help="write only verified benchmark records")
    args = parser.parse_args()
    cases, records = parse(args.log.read_text())
    report(cases)
    if args.save:
        with args.save.open("x") as output:
            output.write("\n".join(records) + "\n")
