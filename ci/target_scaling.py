# SPDX-License-Identifier: BUSL-1.1
"""Compare a shared SPDK target poller with one I/O queue per poller."""
import argparse
import json
from pathlib import Path

from cleaning_report import earliest_cleaning, validate as restored
from command_timing import totals
from durable_report import check
from owner_watch import NS


def devices(row):
    """Check queue placement independently of the launcher's requested CPU mask."""
    cores, opened, closed = row["target_cores"], row["opening"], row["closed"]
    check(cores in (1, 4), "unsupported target CPU budget")
    cpus = [1, 3, 5, 7][:cores]
    per_core = 4 // cores
    check(opened["tick_rate"] == closed["tick_rate"] > 0, "target clock")
    for snapshot in (opened, closed):
        groups = snapshot["groups"]
        check(sorted(g["cpu"] for g in groups) == cpus and
              len({g["name"] for g in groups}) == cores, "missing or overlapping pollers")
        for g in groups:
            check(g["admin_qpairs"] == g["io_qpairs"] == per_core and
                  0 <= g["current_io_qpairs"] <= per_core and
                  0 <= g["current_admin_qpairs"] <= per_core and
                  g["pending_bdev_io"] == 0, "wrong queue placement or outstanding operations")
            if snapshot is opened:
                check(g["current_io_qpairs"] == g["current_admin_qpairs"] == per_core,
                      "inactive queue at open")
        for field in ("num_write_ops", "read_latency_ticks", "write_latency_ticks"):
            check(len(snapshot[field]) == 4 and all(type(n) is int and n >= 0 for n in snapshot[field]),
                  "invalid controller counters")
    check(opened["num_write_ops"] == opened["write_latency_ticks"] == [0]*4, "write before preflight")
    prior = {g["name"]: g for g in opened["groups"]}
    for group in closed["groups"]:
        first = prior.get(group["name"])
        check(first and first["cpu"] == group["cpu"] and
              group["completed_nvme_io"] > first["completed_nvme_io"] > 0,
              "poller migration or inactivity")
    # The AIO devices have already been probed before the NVMe queues
    # connect. Subtract each counter's own baseline to exclude those reads.
    initial = sum(g["completed_nvme_io"] for g in prior.values())
    check(initial <= sum(opened["num_read_ops"]), "unexpected opening commands")

    def change(field):
        delta = [v - u for u, v in zip(opened[field], closed[field])]
        check(len(delta) == 4 and min(delta) > 0, "no target activity on a controller")
        return sum(delta)

    reads, writes = change("num_read_ops"), change("num_write_ops")
    completed = sum(g["completed_nvme_io"] for g in closed["groups"])
    flushes = (completed - initial) - reads - writes
    commits = row["end"]["commit_generations"] - row["before"]["commit_generations"]
    check(2*commits <= flushes and writes >= 2*commits, "missing durable commands")
    us = 1e6 / opened["tick_rate"]
    return (reads, writes, flushes, change("read_latency_ticks") * us / reads,
            change("write_latency_ticks") * us / writes)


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
