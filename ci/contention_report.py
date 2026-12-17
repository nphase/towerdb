# SPDX-License-Identifier: BUSL-1.1
"""Check response timing, graceful shutdown and recovery under controlled CPU sharing."""
import argparse
import json
from pathlib import Path

from contention import CPUS
from durable_report import check
from route_report import load, verify

ORDER = [f"contend-4-uniform-plain-{name}" for name in
         ("alone-1", "target-1", "first-1", "shared-1", "shared-2", "first-2", "target-2", "alone-2",
          "clients-1", "both-1", "both-2", "clients-2")]


def validate(row):
    verify(row)
    variant = row["case"].split("-")[4]
    info, stats = row["info"], row["shutdown"]
    check(info["shards"] == 4 and info["async_probes"] == info["async_appends"] == 1
          and info["rotate_accept"] == info["storage_refusals"] == 0, "server options")
    leaders = followers = 0
    for o in info["owners"]:
        count = o["async_commits"]-o["keys"]
        check(o["append_extents"] > 0 and count == o["probe_reads"] > 0 and
              0 <= o["joined_sets"] <= 7*count, "background or publication work")
        leaders += count
        followers += o["joined_sets"]
    check(leaders+followers == row["SET"]["samples"], "publication total")
    load_stats = row["LOAD"]
    check(0 <= load_stats["drain_ns"] <= row["elapsed_ns"]-6_000_000_000 and
          (load_stats["in_window"] == 192000) == (load_stats["drain_ns"] == 0),
          "deadline and drain")
    dispatch = row["DISPATCH"]
    check(dispatch["after_get"] >= 0 and dispatch["after_set"] >= 0 and
          dispatch["after_get"] + dispatch["after_set"] <= row["GET"]["samples"] and
          dispatch["blocked_ns"] >= 0 and dispatch["other_ns"] >= 0 and
          dispatch["blocked_ns"] + dispatch["other_ns"] ==
          row["GET_SUM"]["dispatch_ns"], "client backlog")
    hz = stats["hz"]
    check(row["ticks"] > 0 and row["client_cpu_ns"] > 0 and
          row["GET"]["p999_ns"] <= row["GET"]["max_ns"] and
          0 < row["GET"]["rtt_p99_ns"] <= row["GET"]["p99_ns"] and
          0 <= row["GET"]["dispatch_p99_ns"] <= row["GET"]["p99_ns"], "client timing")
    check(hz == row["hz"] > 0 and stats["active_ns"] >= row["elapsed_ns"] and
          stats["cpus"] == list(CPUS[variant]) and len(stats["peer_ticks"]) == len(stats["cpus"])
          and all(0 < t <= stats["active_ns"]*hz/1e9+2 for t in stats["peer_ticks"]),
          "CPU sharing")
    check(stats["running"] and stats["exit"] == 0 and 0 < stats["shutdown_ns"] <= 12_000_000_000,
          "server shutdown")


def report(rows):
    check([r["case"] for r in rows] == ORDER, "CPU contention trial order")
    print("| Case | Peer CPU s | GET P99 ms | GET P99.9 ms | Worst GET ms | SET P99 ms | In window | "
          "Drain ms | Good ops/s | Shutdown ms |")
    print("|---|" + "---:|"*9)
    for r in rows:
        validate(r)
        s, g, load_stats = r["shutdown"], r["GET"], r["LOAD"]
        rate = 192000 * 1e9 / (6e9 + load_stats["drain_ns"])
        cpu = sum(s["peer_ticks"]) / s["hz"]
        print(f"| {r['case'].split('plain-')[1]} | {cpu:.2f} | {g['p99_ns']/1e6:,.2f} | "
              f"{g['p999_ns']/1e6:,.2f} | {g['max_ns']/1e6:,.2f} | "
              f"{r['SET']['p99_ns']/1e6:,.2f} | {load_stats['in_window']:,} | "
              f"{load_stats['drain_ns']/1e6:,.2f} | {rate:,.0f} | {s['shutdown_ns']/1e6:,.2f} |")

    print()
    print("| Case | Dispatch P99 µs | GET RTT P99 µs | Blocked GETs | Server CPU s | Client CPU s | "
          "GC commits | Appends | Forwarded |")
    print("|---|" + "---:|"*8)
    for r in rows:
        meta, g = r["info"], r["GET"]
        extents = sum(o["append_extents"] for o in meta["owners"])
        blocked = r["DISPATCH"]["after_get"] + r["DISPATCH"]["after_set"]
        print(f"| {r['case'].split('plain-')[1]} | {g['dispatch_p99_ns']/1e3:,.1f} | "
              f"{g['rtt_p99_ns']/1e3:,.1f} | {blocked:,} | {r['ticks']/r['hz']:.2f} | "
              f"{r['client_cpu_ns']/1e9:.2f} | {meta['checkpoints']} | {extents:,} | "
              f"{meta['reactor_forwarded']:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([load(args.input / name) for name in ORDER] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
