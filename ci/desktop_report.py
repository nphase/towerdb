# SPDX-License-Identifier: BUSL-1.1
"""Validate a desktop comparison without treating a VM boundary as dedicated hardware."""
import argparse
import json
from pathlib import Path
import re
import sys

from desktop_path import COUNT, RATE, SESSIONS, cases, check_recovery, digest
from durable_report import check
from cycle_ledger import expires, replay
from dispatch_report import windows
from fill_report import check_replies

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from stream_check import DeadlineCounts, fields, verify


def check_log(row, path):
    check(digest(path) == row["client_log"], "client log changed")
    check(verify(path) == dict(row["recovery"], checked=0), "independent log replay")
    # Bind every displayed metric to the original log, even values such
    # as SET p99 that are not in the ledger verification result.
    with path.open(encoding="ascii") as f:
        check(fields(f.readline().split()) == row["plan"], "different client plan")
        count = 0
        for line in f:
            name, *parts = line.split()
            if name == "VERSIONS":
                continue  # verified above
            if name == "WINDOW":
                check(count < len(row["windows"]) and fields(parts) == row["windows"][count],
                      "different client window")
                count += 1
            else:
                check(row.get(name) == fields(parts), "different client summary")
        check(count == len(row["windows"]), "missing client windows")


def validate(r, expected, seconds):
    case, place, engine = expected
    check(r["case"] == case and r["engine"] == engine and r["system"] == "Linux"
          and r["restored_with"] == ("native" if engine == "seastar" else "seastar")
          and r["client_system"] == ("Darwin" if place == "macos" else "Linux"),
          "unexpected placement or runtime")
    check(all(re.fullmatch(r"[a-f0-9]{64}", r[k]) for k in ("server_binary", "client_binary", "client_log")),
          "missing binary or log digest")
    check(r["plan"] == dict(keys=COUNT, clients=20, rate=RATE, seconds=seconds, poll_workers=2,
                            windows=1, capacity=1, mixed_records=1, write_keys=COUNT, churn_ms=100,
                            max_value_bytes=8192, max_key_bytes=256, stream_slots=16384,
                            preload_owners=1), "different arrivals")
    px, end, result = r["proxy"], r["end"], r["recovery"]
    check(px["stot"] == SESSIONS and px["econ"] == px["eresp"] == 0 and
          r["cpus"] == dict(target=1, server=2, proxy=3), "proxy sessions or CPU placement")
    config = dict(shards=1, reactor=1, ring=1, ring_start_pct=93, group_sets=8, cache_mib=0,
                  work_budgets=1, pack_reclaim=1, async_writes=1, async_reclaim=1, async_expiry=1,
                  durability="durable", storage_refusals=0, rejected_commands=0,
                  pages_per_shard=16384, key_limit_per_shard=8192)
    check(all(end[k] == v for k, v in config.items()) and end["checkpoints"] > 0
          and end["pages_read"] > 0 and end["async_gets"] > 0 and end["async_commits"] > 0
          and r["written"] >= end["pages_written"] * 4096 > 0 and r["written"] % 4096 == 0
          and r["reopened"] >= end["commit_generations"] > 1, "storage work")
    a, offline = r["activity"], r["offline"]
    check(offline["generation"] >= end["commit_generations"] and 0 < offline["pages"] < 16384
          and 0 < offline["indexed"] <= COUNT, "offline replay")
    check_recovery(a, offline, r["reopened"], r["recovery_bytes"])
    total = RATE * seconds
    accepted, refused = check_replies(r, end, r["GET"]["samples"], total * 17 // 20, total)
    windows(r)
    check(accepted == total * 3 // 20 and not refused, "incomplete schedule")
    _, versions, expected_digest = replay(r)
    check(COUNT - sum(map(expires, versions)) <= end["keys"] <= COUNT, "unexpected final size")
    w = r["windows"]
    deadlines = DeadlineCounts()
    for window in w:
        check(window["gets"] == RATE*17//20 and window["sets"] == RATE*3//20, "window mix")
        deadlines.add(window)
    check(result == dict(commands=total, seconds=seconds, checked=COUNT, digest=expected_digest,
                         late_gets=sum(x["late"] for x in w),
                         peak_backlog=max(x["backlog"] for x in w),
                         over_budget_seconds=sum(x["p99_ns"] >= 250000 for x in w),
                         client_peak_kib=w[-1]["peak_kib"], get_p99_ns=r["GET"]["p99_ns"],
                         get_p999_ns=r["GET"]["p999_ns"]), "client verification")
    check(sum(x["blocked_ns"] for x in w) == r["DISPATCH"]["blocked_ns"]
          and sum(x["other_ns"] for x in w) == r["DISPATCH"]["other_ns"]
          and result["late_gets"] == sum(r["GET_LATE"][k] for k in
                                         ("both", "dispatch_only", "rtt_only", "combined")),
          "window totals")
    return deadlines.summary(r["GET"])


def report(rows, seconds, logs=None):
    order = cases(seconds)
    check(len(rows) == len(order) and len({r["client_log"] for r in rows}) == len(order),
          "missing or duplicated log")
    builds, deadlines = {}, []
    for r, expected in zip(rows, order):
        deadlines.append(validate(r, expected, seconds))
        if logs:
            check_log(r, logs/r["case"])
        for group, name in (("engine", "server_binary"), ("client_system", "client_binary")):
            check(builds.setdefault(r[group], r[name]) == r[name], "binary changed")
    check(len(set(builds.values())) == (2 if seconds == 12 else 4), "missing or duplicated build")
    print("| Client | Server | GET p50 µs | GET p99 µs | GET p99.9 ms | Send to reply p99 µs | "
          "SET p99 ms | Late GETs | Peak backlog | Missed seconds | Longest streak (s) |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, exact in zip(rows, deadlines):
        g, result = r["GET"], r["recovery"]
        print(f'| {r["client_system"]} | {r["engine"]} | {g["p50_ns"]/1e3:,.1f} | '
              f'{g["p99_ns"]/1e3:,.1f} | {g["p999_ns"]/1e6:,.3f} | {g["rtt_p99_ns"]/1e3:,.1f} | '
              f'{r["SET"]["p99_ns"]/1e6:,.3f} | {result["late_gets"]:,} | '
              f'{result["peak_backlog"]:,} | {exact["missed_seconds"]} | {exact["longest_miss_seconds"]} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    cli.add_argument("--logs", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    report([json.loads(line) for line in args.data.read_text().splitlines()],
           12 if args.pilot else 60, args.logs)
