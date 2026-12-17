# SPDX-License-Identifier: BUSL-1.1
"""Merge the isolated server and client measurement rows, excluding startup logs."""
import argparse
from pathlib import Path
import re

from durable_report import check
from reactor_report import (GROUPS, LATE, LATENCY, SUMS, parse_dispatch, parse_load,
                            validate_dispatch, validate_late)

FIELDS = {
    "DRIVER": {"elapsed_ns", "retrans"},
    "HOST": {"elapsed_ns", "server_millicpu", "proxy_millicpu", "retrans"},
    "INFO": {"keys", "rejected_commands", "async_gets", "async_commits", "async_writes",
             "overlap_reads", "read_depth", "cache_mib", "cache_page_hits", "cache_page_misses",
             "profile_get", "checkpoints", "reactor_queue_depth", "hardware_crc32c"},
    "GET_LATE": LATE,
}
PROFILE = {"get_samples", "get_total_p99_ns", "reactor_active_ge250us", "reactor_active_max_ns"}
ORDER = [(mode, dist, 0) for dist in ("uniform", "hot")
         for mode in ("direct", "local", "peer", "peer", "local", "direct")]
ORDER += [("peer", dist, 1) for dist in ("uniform", "hot")]


def validate(index, row):
    mode, dist, profile = ORDER[index]
    required = {"CASE", "keys", "DRIVER", "LOAD", "DISPATCH", "GET", "GET_SUM",
                "SET", "SET_SUM", "HOST", "INFO"}
    if dist == "hot":
        required |= GROUPS | {"GET_LATE"}
    check(row.keys() == required, f"incomplete trial {index}")
    info = row["INFO"]
    check(info["keys"] == 4097 + index and info["profile_get"] == profile, "fixture")
    check(info["rejected_commands"] == info["checkpoints"] == info["reactor_queue_depth"] == 0,
          "server rejection, checkpoint or backlog")
    check(info["async_writes"] == info["overlap_reads"] == 1 and info["read_depth"] == 8
          and info["cache_mib"] == 4 and info["hardware_crc32c"] == 1, "reactor settings")
    check(info["async_commits"] == 4096 + 5361 + 1 and 0 < info["async_gets"] <= 30639,
          "unexpected asynchronous I/O counts")
    check(info["cache_page_hits"] + info["cache_page_misses"] == 3 * (36000 + (4096 if index else 0)),
          "unexpected page totals")
    if profile:
        check(info["get_samples"] == 30639 and info["get_total_p99_ns"] > 0, "server profile")
        check(bool(info["reactor_active_ge250us"]) == (info["reactor_active_max_ns"] >= 250000),
              "active pass threshold")
    check(row["DRIVER"]["elapsed_ns"] >= 8_000_000_000 + row["LOAD"]["drain_ns"] and
          row["HOST"]["elapsed_ns"] >= 8_000_000_000, "short measurement interval")
    check(row["HOST"]["server_millicpu"] > 0 and
          (row["HOST"]["proxy_millicpu"] == 0) == (mode == "direct"), "CPU accounting")
    counts = {"GET": 30639, "SET": 5361}
    if dist == "hot":
        counts.update(GET_HOT=27630, GET_COLD=3009)
        for key in SUMS:
            check(row["GET_SUM"][key] == row["GET_HOT_SUM"][key] + row["GET_COLD_SUM"][key],
                  "hot and cold totals")
        validate_late(row, counts["GET"])
    for op, count in counts.items():
        check(row[op]["samples"] == count, "client sample count")
        values = [row[op][k] for k in ("p50_ns", "p99_ns", "p999_ns", "p9999_ns", "max_ns")]
        check(values == sorted(values) and values[0] > 0, "latency order")
        sums = row[op + "_SUM"]
        check(sums["rtt_ns"] + sums["dispatch_ns"] == sums["elapsed_ns"], "client totals")
    validate_dispatch(row)
    check(row["LOAD"]["drain_ns"] <= max(row[x]["max_ns"] for x in ("GET", "SET")),
          "drain time")


def parse(log):
    rows = [{} for _ in ORDER]
    clean, done = [[] for _ in rows], []
    for line in log.splitlines():
        if line.startswith("M6_COMPLETE "):
            done.append(line)
            continue
        if not line.startswith("M6 "):
            continue
        _, number, payload = line.split(" ", 2)
        check(number.isdecimal() and payload.strip(), "invalid trial row")
        i = int(number)
        check(0 <= i < len(rows), "trial number")
        row = rows[i]
        mode, dist, profile = ORDER[i]
        name = payload.split()[0].split("=")[0]
        check(name not in row, "duplicate row")
        if name == "CASE":
            check(payload == f"CASE {mode} {dist} {profile}", "trial order")
            row[name] = True
        elif name == "keys":
            expected = "keys=4096 value_bytes=8192 clients=16 rate=4500 seconds=8"
            if dist == "hot":
                expected += " hot_keys=128 hot_percent=90"
            check(payload == expected, "workload")
            row[name] = True
        elif name == "DISPATCH":
            row[name] = parse_dispatch(payload)
        elif name == "LOAD":
            row[name] = parse_load(payload, 36000)
        else:
            fields = payload.split()[1:]
            check(all(re.fullmatch(r"[a-z0-9_]+=\d+", item) for item in fields), "invalid metric")
            data = {k: int(v) for k, v in (f.split("=") for f in fields)}
            keys = FIELDS.get(name, SUMS if name.endswith("_SUM") else LATENCY)
            if name == "INFO" and profile:
                keys = keys | PROFILE
            check(data.keys() == keys and len(data) == len(fields), "metric fields")
            row[name] = data
        clean[i].append(line)
    check(sorted(done) == ["M6_COMPLETE client", "M6_COMPLETE server"], "both hosts must finish")
    for index, row in enumerate(rows):
        validate(index, row)
    return rows, [line for group in clean for line in group] + sorted(done)


def report(rows):
    print("| Keys | Route | GET P99 | P99.9 | Dispatch P99 | RTT P99 | SET P99 | "
          "Blocked GETs | Ops/s | DB / proxy vCPU |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for (mode, dist, profile), row in zip(ORDER, rows):
        get, wait, host = row["GET"], row["DISPATCH"], row["HOST"]
        times = [get[k] for k in ("p99_ns", "p999_ns", "dispatch_p99_ns", "rtt_p99_ns")]
        times.append(row["SET"]["p99_ns"])
        route = mode + (" profiled" if profile else "")
        # A listener may wait for a remote driver to boot. Suppress CPU
        # averages where the process interval exceeds the client by >1 s.
        cpu = f"{host['server_millicpu']/1000:.3f} / {host['proxy_millicpu']/1000:.3f}"
        if abs(host["elapsed_ns"] - row["DRIVER"]["elapsed_ns"]) > 1_000_000_000:
            cpu = "—"
        cells = [dist, route, *(f"{v/1000:,.1f}" for v in times),
                 f"{wait['after_get'] + wait['after_set']:,}", f"{row['LOAD']['in_window']/8:,.3f}",
                 cpu]
        print("| " + " | ".join(cells) + " |")
    print()
    print("| Profiled peer | Server GET P99 (µs) | Client GET P99 (µs) | "
          "Active passes ≥250 µs | Longest active pass (µs) |")
    print("|---|---:|---:|---:|---:|")
    for (_, dist, profile), row in zip(ORDER, rows):
        if profile:
            info = row["INFO"]
            print(f"| {dist} | {info['get_total_p99_ns']/1000:,.1f} | {row['GET']['p99_ns']/1000:,.1f} | "
                  f"{info['reactor_active_ge250us']:,} | {info['reactor_active_max_ns']/1000:,.1f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("logs", nargs="+", type=Path)
    cli.add_argument("--clean", type=Path)
    args = cli.parse_args()
    trials, lines = parse("\n".join(f.read_text(errors="replace") for f in args.logs))
    if args.clean:
        args.clean.write_text("\n".join(lines) + "\n")
    report(trials)
