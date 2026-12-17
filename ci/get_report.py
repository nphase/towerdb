# SPDX-License-Identifier: BUSL-1.1
"""Check unprofiled get-comparison.sh runs and generate the result tables."""
from argparse import ArgumentParser
from pathlib import Path
import re

from durable_report import check
from reactor_report import (GROUPS, LATE, LATENCY, SUMS, parse_dispatch, parse_load,
                            validate_dispatch, validate_late)

METRICS = {"server_millicpu", "keys", "rejected_commands", "profile_get", "async_gets",
           "async_commits", "cache_page_hits", "cache_page_misses", "checkpoints"}


def validate(row, rate, hot):
    total = rate * 8
    required = METRICS | {"GET", "GET_SUM", "SET", "SET_SUM"}
    if hot:
        required |= GROUPS | {"GET_LATE"}
    if "hardware_crc32c" in row:
        check(row["hardware_crc32c"] in (0, 1), "CRC32C flag")
        required.add("hardware_crc32c")
    if "LOAD" in row:
        required.add("LOAD")
    if "DISPATCH" in row:
        required.add("DISPATCH")
    check(row.keys() == required, "incomplete client or server data")
    if "DISPATCH" in row:
        validate_dispatch(row)
    check(row["profile_get"] == row["rejected_commands"] == row["checkpoints"] == 0,
          "unexpected profiling, rejection or checkpoint")
    check(row["keys"] == 4096 and row["server_millicpu"] > 0, "fixture or CPU")
    gets, sets = row["GET"]["samples"], row["SET"]["samples"]
    check(gets + sets == total and 0 < row["async_gets"] <= gets, "request counts")
    check(row["async_commits"] == 4096 + sets, "durable commit count")
    check(row["cache_page_hits"] + row["cache_page_misses"] == 3 * total, "page count")
    if hot:
        validate_late(row, gets)
        for name in SUMS:
            check(row["GET_SUM"][name] == row["GET_HOT_SUM"][name] + row["GET_COLD_SUM"][name],
                  "hot and cold totals")
        check(row["GET_HOT"]["samples"] + row["GET_COLD"]["samples"] == gets, "hot samples")
    for op in ("GET", "SET", "GET_HOT", "GET_COLD") if hot else ("GET", "SET"):
        latency = row[op]
        values = [latency[k] for k in ("p50_ns", "p99_ns", "p999_ns", "p9999_ns", "max_ns")]
        check(values == sorted(values) and values[0] > 0, "latency order")
        sums = row[op + "_SUM"]
        check(sums["rtt_ns"] + sums["dispatch_ns"] == sums["elapsed_ns"], "client totals")
    if "LOAD" in row:
        check(row["LOAD"]["drain_ns"] <= max(row[x]["max_ns"] for x in ("GET", "SET")),
              "drain exceeds maximum response time")


def parse(text, rates, original_first=False, legacy=False):
    first, second = ("before", "src") if original_first else ("src", "before")
    expected = [(tree, dist, rate) for rate in rates for dist in ("uniform", "hot")
                for tree in (first, second, second, first)]
    rows, clean, counts = [], [], {}
    row = None
    for line in text.splitlines():
        if line.startswith("CASE "):
            check(len(rows) < len(expected), "extra trial")
            tree, dist, rate = expected[len(rows)]
            case = f"CASE {tree} {dist}" + ("" if legacy else f" {rate}")
            check(line == case, "unexpected trial order")
            row = {}
            rows.append(row)
        elif row is None:
            continue
        elif line.startswith("keys="):
            workload = f"keys=4096 value_bytes=8192 clients=16 rate={rate} seconds=8"
            if dist == "hot":
                workload += " hot_keys=128 hot_percent=90"
            check(line == workload and "workload" not in row, "workload")
            row["workload"] = True
        elif line.startswith("DISPATCH"):
            check("DISPATCH" not in row and not legacy, "duplicate or unexpected DISPATCH")
            row["DISPATCH"] = parse_dispatch(line)
        elif line.startswith("LOAD"):
            check("LOAD" not in row and not legacy, "duplicate or unexpected LOAD")
            row["LOAD"] = parse_load(line, rate * 8)
        elif line.startswith(("GET", "SET")):
            name, *fields = line.split()
            check(name not in row and all(re.fullmatch(r"[a-z0-9_]+=\d+", f) for f in fields),
                  "invalid client data")
            data = {k: int(v) for k, v in (f.split("=") for f in fields)}
            keys = LATE if name == "GET_LATE" else SUMS if name.endswith("_SUM") else LATENCY
            check(data.keys() == keys and len(data) == len(fields), "unexpected fields")
            row[name] = data
        elif line.partition(":")[0] in METRICS | {"hardware_crc32c"}:
            k, v = line.split(":")
            check(k not in row and v.isdigit(), "invalid metric")
            row[k] = int(v)
        else:
            continue
        clean.append(line)
    check(len(rows) == len(expected), "missing trial")
    check(sum("DISPATCH" in r for r in rows) in (0, len(rows)), "partial DISPATCH data")
    crc = {}
    for (tree, dist, rate), row in zip(expected, rows):
        flag = row.get("hardware_crc32c")
        check(crc.setdefault(tree, flag) == flag, "inconsistent CRC32C selection")
        check(row.pop("workload", False) and ("LOAD" in row) != legacy, "missing load data")
        validate(row, rate, dist == "hot")
        mix = (row["GET"]["samples"], row["SET"]["samples"])
        check(counts.setdefault(rate, mix) == mix, "changed read/write mix")
    check(None not in crc.values() or all(v is None for v in crc.values()), "partial CPU flags")
    return list(zip(expected, rows)), clean


def report(rows):
    print("| Keys | Build | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | vCPU | In-window ops/s | Drain ms |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for (tree, dist, _), row in rows:
        get = row["GET"]
        times = [get[k] for k in ("p99_ns", "p999_ns", "dispatch_p99_ns", "rtt_p99_ns")]
        times.append(row["SET"]["p99_ns"])
        load = row.get("LOAD")
        cells = [dist, "old" if tree == "before" else "new", *(f"{v/1e6:.3f}" for v in times),
                 f"{row['server_millicpu']/1000:.3f}", f"{load['in_window']/8:.3f}" if load else "—",
                 f"{load['drain_ns']/1e6:.6f}" if load else "—"]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    parser = ArgumentParser()
    parser.add_argument("log", type=Path)
    parser.add_argument("rates", type=int, nargs="+")
    parser.add_argument("--original-first", action="store_true")
    parser.add_argument("--legacy", action="store_true")
    parser.add_argument("--clean", type=Path)
    args = parser.parse_args()
    trials, lines = parse(args.log.read_text(), args.rates, args.original_first, args.legacy)
    if args.clean:
        args.clean.write_text("\n".join(lines) + "\n")
    for pos in range(0, len(trials), 8):
        report(trials[pos:pos + 8])
        print()
