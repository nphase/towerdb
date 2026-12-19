# SPDX-License-Identifier: BUSL-1.1
"""Validate identical initial images, scheduled arrivals, storage work and recovered values."""
import argparse
import json
from pathlib import Path
import re
import uuid

from cycle_ledger import expires, layout, requests, SIZES, width
from durable_report import check
from file_cycle_report import validate as validate_cycle
from owner_watch import LIMIT, validate as validate_watch, validate_timing


def validate(row, *, plain=False, clients=20, owner_sockets=None):
    seed = row["seed"]
    n, seconds = row["plan"]["keys"], row["plan"]["seconds"]
    check(row["before"].get("reclaim_pause_us", 0) == row["end"].get("reclaim_pause_us", 0),
          "changed pause setting")
    check(seed["count"] == n and seed["seconds"] == seconds and
          seed["pages"] == row["end"]["nvme_shard_pages"] and
          row["start_ns"] > 0 and row["coherent_info"] is True, "matched schedule")
    validate_cycle(row, restored=True, clients=clients, owner_sockets=owner_sockets)
    state, prep, sizes = seed["state"], seed["preparation"], seed["initial"]
    check(row["restored"] == seed["sha256"] and len(set(seed["sha256"])) == 4 and
          len(seed["sha256"]) == len(seed["uuids"]) == 4 and
          len(set(uuid.UUID(v) for v in seed["uuids"])) == 4 and
          all(re.fullmatch("[0-9a-f]{64}", v) for v in seed["sha256"]), "image identities")
    check(sizes == row["initial"] and prep["groups"] == row["PRELOAD"]["groups"] and
          prep["elapsed_ns"] > 0 and state["keys"] == n and
          state["commit_generations"] == row["before"]["commit_generations"] and
          state["checkpoints"] == state["storage_refusals"] == 0 and
          [o["async_commits"] for o in state["owners"]] == [s["groups"] for s in sizes] and
          [o["keys"] for o in state["owners"]] == row["checked"] and
          seed["written"] == [(1 + s["pages"] + s["groups"])*4096 for s in sizes] and
          sum(seed["written"]) == state["pages_written"]*4096, "seed publications")
    opening, closed = row["opening"], row["closed"]
    check(opening["bytes_written"] == [0]*4 and closed["bytes_written"] == row["written"],
          "opening or closing writes")
    for field in ("num_read_ops", "bytes_read"):
        check(len(opening[field]) == len(closed[field]) == 4 and
              all(0 < a < b for a, b in zip(opening[field], closed[field])), "controller reads")
    check(all(size % 4096 == 0 for size in opening["bytes_read"] + closed["bytes_read"]),
          "controller read alignment")
    check(sum(w["blocked_ns"] + w["other_ns"] for w in row["windows"]) == row["GET_SUM"]["dispatch_ns"] > 0
          and row["LOAD"]["drain_ns"] >= 0 and
          (row["LOAD"]["drain_ns"] > 0) == (row["windows"][-1]["backlog"] > 0),
          "dispatch totals or drain time")
    if plain:
        check(row.get("owner_recording") is False and "owner_watch" not in row and
              "owner_timing" not in row and "target_cores" in row, "unexpected server instrumentation")
        return
    check("owner_recording" not in row and "owner_watch" in row, "missing owner recording")
    validate_watch(row["owner_watch"], 4, seconds * 10**9)
    if "owner_timing" in row:
        validate_timing(row["owner_timing"], row["owner_watch"], row["start_ns"], seconds * 10**9)


def activity(row):
    ops = [e for owner in row["owner_watch"] for e in owner["io"]]
    phases = [e for owner in row["owner_watch"] for e in owner["phases"]]
    return [sum(e[0] == k for e in ops) for k in "RWF"] + [
        sum(e[-1] >= LIMIT for e in ops), len(phases), max((e[2]-e[1] for e in phases), default=0)]


def logical_bytes(row):
    # The numerator includes all host writes through termination. The
    # denominator includes only the key and value in each accepted SET.
    p = row["plan"]
    refused = row["REFUSED_SLOTS"]
    return sum(sum(SIZES[width(i)]) for slot, (i, write) in
               enumerate(requests(p["keys"], p["seconds"]*p["rate"]))
               if write and f"s{slot}" not in refused)


def earliest_cleaning(row):
    # Before the first relocation, only SETs and expiry tombstones can
    # occupy data pages. Charge a separate extent to every scheduled SET
    # and immediately charge one tombstone to every TTL, even if refused
    # or subsequently overwritten. Descriptors occupy fixed slots.
    p = row["plan"]
    owners = layout(p["keys"])
    pages = [s["pages"] for s in row["initial"]]
    info = row["end"]
    span = info["nvme_shard_pages"] - 7
    threshold = (span * info["ring_start_pct"] + 99) // 100
    check(max(pages) < threshold, "initial cleanup already possible")
    for slot, (key, write) in enumerate(requests(p["keys"], p["rate"]*p["seconds"])):
        if write:
            owner = owners[key]
            pages[owner] += width(key) + 1 + int(expires(slot + 1))
            if pages[owner] >= threshold:
                return slot * 10**9 // p["rate"]
    return None


def report(rows, pacing=False):
    if pacing:
        order = [(1000000, 75, x) for x in (0, 4000, 4000, 0)]
    else:
        order = [(16000, 75, 0), (16000, 95, 0)] + [(1000000, x, 0) for x in (75, 95, 95, 75)]
    check([(r["plan"]["keys"], r["end"]["ring_start_pct"], r["end"].get("reclaim_pause_us", 0))
           for r in rows] == order, "missing or reordered trial")
    check(len({r["case"] for r in rows}) == len(rows), "duplicate trial")
    check(all("owner_timing" not in r for r in rows), "unexpected timing extension")
    for r in rows:
        validate(r)
    for group in ((rows,) if pacing else (rows[:2], rows[2:])):
        check(all(r["seed"] == group[0]["seed"] and r["opening"] == group[0]["opening"]
                  for r in group), "unmatched images or startup reads")
    for r in rows:
        bound = earliest_cleaning(r)
        if r["end"]["ring_start_pct"] == 95:
            check(bound is None, "control could reach its trigger")
        elif r["plan"]["keys"] == 1000000:
            check(bound is not None and
                  all(w["second"] * 10**9 + w["max_ns"] < bound for w in r["windows"][:20]),
                  "early window may overlap cleaning")
    column = "Pause µs" if pacing else "Trigger"

    def setting(r):
        return str(r["end"]["reclaim_pause_us"]) if pacing else str(r["end"]["ring_start_pct"])+"%"

    print(f"| Keys | {column} | GET p50 ms | GET p99 ms | GET p99.9 ms | SET p99 ms | Late GETs | Peak backlog | Refused |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        g, w = r["GET"], r["windows"]
        print(f'| {sum(r["checked"]):,} | {setting(r)} | {g["p50_ns"]/1e6:.3f} | '
              f'{g["p99_ns"]/1e6:.3f} | {g["p999_ns"]/1e6:.3f} | {r["SET"]["p99_ns"]/1e6:.3f} | '
              f'{sum(x["late"] for x in w):,} | {max(x["backlog"] for x in w):,} | {r["CAPACITY"]["refused"]:,} |')
    print()
    print(f"| Keys | {column} | Cleanups | Controller writes MB | Bytes per input byte | Slow reads / writes / flushes | Long check gaps | Long phases | Longest phase ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        reads, writes, flushes, gaps, count, peak = activity(r)
        total = sum(r["written"])
        print(f'| {sum(r["checked"]):,} | {setting(r)} | {r["end"]["checkpoints"]:,} | '
              f'{total/1e6:.2f} | {total/logical_bytes(r):.2f} | {reads:,} / {writes:,} / {flushes:,} | '
              f'{gaps:,} | {count:,} | {peak/1e6:.3f} |')

    print()
    print(f"| Run at 1M keys | {column} | Late GETs in first 20 s | Late GETs in last 40 s | Worst second p99 ms | Dispatch p99 ms | Send to reply p99 ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    trials = [r for r in rows if r["plan"]["keys"] == 1000000]
    for i, r in enumerate(trials, 1):
        g, w = r["GET"], r["windows"]
        print(f'| {i} | {setting(r)} | {sum(x["late"] for x in w[:20]):,} | '
              f'{sum(x["late"] for x in w[20:]):,} | {max(x["p99_ns"] for x in w)/1e6:.3f} | '
              f'{g["dispatch_p99_ns"]/1e6:.3f} | {g["rtt_p99_ns"]/1e6:.3f} |')

    print()
    print(f"| Run at 1M keys | {column} | Completed by 60 s | End backlog | Drain ms | "
          "Successes/s including drain | GET dispatch time waiting for prior replies |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for i, r in enumerate(trials, 1):
        load = r["LOAD"]
        rate = load["completed"] / (r["plan"]["seconds"] + load["drain_ns"]/1e9)
        wait = sum(w["blocked_ns"] for w in r["windows"])
        share = wait / r["GET_SUM"]["dispatch_ns"]
        print(f'| {i} | {setting(r)} | {load["in_window"]:,} | {r["windows"][-1]["backlog"]:,} | '
              f'{load["drain_ns"]/1e6:,.3f} | {rate:,.1f} | {share:.3%} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    cli.add_argument("--pacing", action="store_true")
    args = cli.parse_args()
    report([json.loads(line) for line in args.data.read_text().splitlines()], args.pacing)
