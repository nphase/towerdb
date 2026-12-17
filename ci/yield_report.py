# SPDX-License-Identifier: BUSL-1.1
"""Compare the two read admission policies on a disposable SPDK target."""
import argparse
import json
from pathlib import Path
from durable_report import check
from reactor_report import parse_dispatch, parse_load
from stall_report import read_trial

ORDER = [(kind, dist, mode) for kind, dist in [
    ("plain", "uniform"), ("plain", "hot"), ("trace", "uniform"), ("trace", "hot"), ("plain", "clean")
] for mode in ("base-1", "yield-1", "yield-2", "base-2")]
COUNTERS = ("yield_reads", "reactor_read_yields", "reactor_maintenance_yields", "reactor_queue_peak",
            "async_read_full", "server_millicpu", "checkpoints", "async_gets", "async_commits",
            "reactor_queue_depth", "rejected_commands", "keys", "pages_written", "logical_bytes")


def measure(path, kind, dist, rate=4500):
    lines = (path / "client").read_text().splitlines()
    workload = f"keys=4096 value_bytes=8192 clients=16 rate={rate} seconds=8"
    if dist == "hot":
        workload += " hot_keys=128 hot_percent=90"
    check(lines[0] == workload, "changed workload")
    info = dict(line.split(":", 1) for line in (path / "info").read_text().splitlines() if ":" in line)
    required = dict(reactor="1", profile_get="0", durability="durable", cache_mib="4",
                    async_writes="1", read_depth="8", overlap_reads="1")
    check(all(info[k] == v for k, v in required.items()), "server configuration")
    result = {k: int(info[k]) for k in COUNTERS}
    for line in lines:
        if line.startswith("LOAD "):
            result["load"] = parse_load(line, rate * 8)
        if line.startswith("DISPATCH "):
            result["dispatch"] = parse_dispatch(line)
        if line.startswith(("GET ", "SET ", "GET_SUM ", "SET_SUM ")):
            name, *fields = line.split()
            check(name not in result, "duplicate client metric")
            result[name] = {k: int(v) for k, v in (f.split("=") for f in fields)}
    if kind == "trace":
        detail = read_trial(path)
        result["gap_max_ns"] = detail["gap_max_ns"]
        result["gap_count"] = detail["gap_count"]
    else:
        check(not any(line.startswith("CLIENT ") for line in lines), "unexpected trace")
    return result


def report(rows):
    check(len(rows) == len(ORDER), "incomplete comparison")
    print("| Workload | Mode | GET P99 | P99.9 | SET P99 | Ops/s | vCPU | Deferred | Queue peak | Max gap |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row, (kind, dist, mode) in zip(rows, ORDER):
        enabled = mode.startswith("yield")
        check(row["case"] == f"{kind}-{dist}-{mode}" and row["yield_reads"] == enabled, "case")
        check(row["async_commits"] == 9457 and row["keys"] == 4096 and 0 < row["async_gets"] <= 30639
              and row["rejected_commands"] == row["reactor_queue_depth"] == 0, "server totals")
        check(row["checkpoints"] == (2 if dist == "clean" else 0), "maintenance progress")
        check(row["reactor_queue_peak"] <= 16 and row["server_millicpu"] > 0, "occupancy")
        if enabled:
            check(not row["async_read_full"] and row["reactor_maintenance_yields"] > 0, "unexpected spin")
        else:
            check(not row["reactor_read_yields"] and not row["reactor_maintenance_yields"], "unexpected yield")
        for op, count in (("GET", 30639), ("SET", 5361)):
            data, sums = row[op], row[op + "_SUM"]
            check(data["samples"] == count and 0 < data["p50_ns"] <= data["p99_ns"] <= data["p999_ns"]
                  <= data["p9999_ns"] <= data["max_ns"], "client totals")
            check(sums["rtt_ns"] + sums["dispatch_ns"] == sums["elapsed_ns"], "client timings")
        load = row["load"]
        check(load["completed"] == 36000 and 0 <= load["in_window"] <= 36000 and
              (load["in_window"] == 36000) == (load["drain_ns"] == 0), "window")
        delay = row["dispatch"]
        check(delay["blocked_ns"] + delay["other_ns"] == row["GET_SUM"]["dispatch_ns"], "dispatch")
        times = [row["GET"]["p99_ns"], row["GET"]["p999_ns"], row["SET"]["p99_ns"]]
        gap = "—"
        if kind == "trace":
            check(bool(row["gap_count"]) == (row["gap_max_ns"] >= 250000), "gap count")
            gap = f"{row['gap_max_ns']/1000:,.1f}" if row["gap_count"] else "<250"
        cells = [dist + (" traced" if kind == "trace" else ""), mode, *(f"{v/1000:,.1f}" for v in times),
                 f"{load['in_window']/8:,.3f}", f"{row['server_millicpu']/1000:.3f}",
                 str(row["reactor_read_yields"]), str(row["reactor_queue_peak"]), gap]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("fairness", type=Path)
    cli.add_argument("cleaning", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = []
    for kind, dist, mode in ORDER:
        name = f"{kind}-{dist}-{mode}"
        root = args.cleaning if dist == "clean" else args.fairness
        rows.append(dict(case=name, **measure(root / name, kind, dist)))
    report(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows))
