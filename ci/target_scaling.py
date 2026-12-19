# SPDX-License-Identifier: BUSL-1.1
"""Compare a shared SPDK target poller with one I/O queue per poller."""
import argparse
import json
from pathlib import Path

from cleaning_report import earliest_cleaning, validate as restored
from command_timing import totals
from durable_report import check
from owner_watch import NS
from nvme_activity import queue_activity


def devices(row):
    activity = queue_activity(row["target_cores"], row["opening"], row["closed"])
    _, writes, flushes, *_ = activity
    commits = row["end"]["commit_generations"] - row["before"]["commit_generations"]
    check(2*commits <= flushes and writes >= 2*commits, "missing durable commands")
    return activity


def validate(r, *, plain=False, clients=20):
    restored(r, plain=plain, clients=clients)
    check(r["end"]["ring_start_pct"] == 95 and r["end"]["reclaim_pause_us"] == 0
          and earliest_cleaning(r) is None, "control could reach the cleaning trigger")
    counts = devices(r)
    if plain:
        return counts
    check("owner_timing" in r, "missing timing extension")
    _, bins = totals(r, r["plan"]["seconds"] * NS)
    check(all(0 < bins[4*i] <= n for i, n in enumerate(counts[:3])), "completion coverage")
    return counts


def report(rows, *, plain=False):
    order = [(1_000_000, n) for n in (1, 4, 4, 1)]
    if not plain:
        order = [(16_000, 1), (16_000, 4)] + order
    check([(r["plan"]["keys"], r["target_cores"]) for r in rows] == order
          and len({r["case"] for r in rows}) == len(order), "wrong order or duplicate run")
    for group in ((rows,) if plain else (rows[:2], rows[2:])):
        first = group[0]
        check(all(r["seed"] == first["seed"] and r["plan"] == first["plan"] and
                  r["digest"] == first["digest"] and
                  all(r["opening"][field] == first["opening"][field]
                      for field in ("bytes_read", "num_read_ops", "tick_rate")) for r in group),
              "unmatched images, workload or recovery")
    measurements = [validate(r, plain=plain) for r in rows]
    print("| Keys | Cores | GET p50 ms | GET p99 ms | GET p99.9 ms | Send to reply p99 ms | "
          "SET p99 ms | Late GETs | Peak backlog | Drain ms | Refused |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        g, w = r["GET"], r["windows"]
        print(f'| {r["plan"]["keys"]:,} | {r["target_cores"]} | {g["p50_ns"]/1e6:.3f} | '
              f'{g["p99_ns"]/1e6:.3f} | {g["p999_ns"]/1e6:.3f} | {g["rtt_p99_ns"]/1e6:.3f} | '
              f'{r["SET"]["p99_ns"]/1e6:.3f} | {sum(t["late"] for t in w):,} | '
              f'{max(t["backlog"] for t in w):,} | {r["LOAD"]["drain_ns"]/1e6:.3f} | '
              f'{r["CAPACITY"]["refused"]:,} |')
    print()
    print("| Keys | Cores | Target reads | Writes | Flushes | Mean read µs | Mean write µs | "
          "NVMe completions per poller after opening |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, (reads, writes, flushes, read_us, write_us) in zip(rows, measurements):
        opening = {g["cpu"]: g["completed_nvme_io"] for g in r["opening"]["groups"]}
        groups = sorted(r["closed"]["groups"], key=lambda g: g["cpu"])
        deltas = " / ".join(f'{g["completed_nvme_io"]-opening[g["cpu"]]:,}' for g in groups)
        print(f'| {r["plan"]["keys"]:,} | {r["target_cores"]} | {reads:,} | {writes:,} | {flushes:,} | '
              f'{read_us:.1f} | {write_us:.1f} | {deltas} |')
    if plain:
        return
    print()
    print("| Keys | Cores | Complete seconds | Reads ≥250 µs / total | Writes ≥250 µs / total | "
          "Flushes ≥250 µs / total | Long read check gaps |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        n, b = totals(r, r["plan"]["seconds"] * NS)
        pairs = " | ".join(f"{b[i+1]:,} / {b[i]:,}" for i in (0, 4, 8))
        print(f'| {r["plan"]["keys"]:,} | {r["target_cores"]} | {n} | {pairs} | {b[2]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    cli.add_argument("--no-owner-watch", action="store_true")
    args = cli.parse_args()
    report([json.loads(line) for line in args.data.read_text().splitlines()], plain=args.no_owner_watch)
