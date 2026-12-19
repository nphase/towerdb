# SPDX-License-Identifier: BUSL-1.1
"""Account for packed initial commands and mixed traffic on four file-backed owners."""
import argparse
import json
from pathlib import Path

from cycle_ledger import layout, replay, SIZES, width
from cycle_report import outcomes
from dispatch_report import windows
from fill_report import check_replies
from independent_report import widths
from durable_report import check


def initial(count):
    # The eight loader workers stripe by ID. Every owner commits groups
    # independently, so the order between workers cannot change packing.
    result = [dict(keys=0, groups=0, pages=0) for _ in range(4)]
    sizes = [20 + k + v for k, v in SIZES]
    pending = [[[] for _ in range(4)] for _ in range(8)]

    def seal(dest, batch):
        used = 0
        for size in batch:
            if used + 16 > 4096 or used + size > 3 * 4096:
                dest["pages"] += (used + 4095) // 4096
                used = 0
            used += size
        dest["pages"] += (used + 4095) // 4096
        dest["groups"] += 1
        batch.clear()

    for i, owner in enumerate(layout(count)):
        batch = pending[i % 8][owner]
        result[owner]["keys"] += 1
        batch.append(sizes[width(i)])
        if len(batch) == 7:
            seal(result[owner], batch)
    for worker in pending:
        for dest, batch in zip(result, worker):
            if batch:
                seal(dest, batch)
    return result


def validate(row, *, restored=False, clients=20, owner_sockets=None):
    n = row["plan"]["keys"]
    extra = dict(verify_preload=1) if restored else {}
    if owner_sockets is not None:
        rate, seconds, mode = owner_sockets
        check(n == 58000 and restored and clients == 20 and mode in (1, 2, 3, 4)
              and seconds in (8, 60) and rate in (3000, 16000), "unexpected socket trial")
        pages = 131072
        extra.update(owner_sockets=mode, sockets=20 if mode == 1 else 80)
    else:
        check(n in (16000, 1000000), "unexpected population")
        rate = 3000
        seconds, pages = (8, 9600) if n == 16000 else (60, 580000)
    check(clients == 20 or (restored and clients in (40, 60)), "unsupported connection count")
    if clients != 20:
        extra["key_lanes"] = 20
    check(row["plan"] == dict(keys=n, clients=clients, rate=rate, seconds=seconds, windows=1,
                              poll_workers=2, mixed_records=1, write_keys=n, max_value_bytes=8192,
                              max_key_bytes=256, capacity=1, churn_ms=100, preload_owners=4,
                              stream_slots=16384, **extra), "schedule")
    prev, end = row["before"], row["end"]
    trigger = end["ring_start_pct"] if restored else 75
    check(trigger in (75, 95), "cleaning trigger")
    settings = dict(shards=4, ring=1, cache_mib=0, nvme_shard_pages=pages, nvme_set_members=4,
                    native_mtls=1, read_depth=8, async_writes=1, async_probes=1, async_reclaim=1,
                    coalesce_reclaim=1, group_sets=8, pace_groups=1, work_budgets=1, async_expiry=1,
                    ring_start_pct=trigger, scale_reclaim=1, pack_reclaim=1, rejected_commands=0)
    for info in (prev, end):
        owners = info["owners"]
        check(all(info[k] == v for k, v in settings.items()) and
              [o["cpu"] for o in owners] == [2, 4, 6, 8] and
              all(min(o.values()) >= 0 for o in owners), "server configuration")
        # Older INFO sampled per-owner fields after reading the totals.
        # Both observations must fit between the snapshot and recovery.
        base = sum(1 + o["async_commits"] + o["expiry_commits"] for o in owners)
        if restored:
            base += row["seed"]["preparation"]["groups"]
        observed = base + sum(o["ring_async_commits"] for o in owners)
        check(sum(o["keys"] for o in owners) == info["keys"] and
              base + info["checkpoints"] == info["commit_generations"] <= observed <= row["reopened"],
              "publication counters")
        if row.get("coherent_info"):
            check(info["commit_generations"] == observed, "owner publication mismatch")
    batch = row["PRELOAD"]
    sizes = initial(n)
    initial_writes = 0 if restored else sum(1 + o["groups"] + o["pages"] for o in sizes)
    check(sizes == row["initial"] and row["checked"] == [o["keys"] for o in sizes] and
          sum(o["groups"] for o in sizes) == batch["groups"] and
          prev["keys"] == n and prev["checkpoints"] == prev["storage_refusals"] == 0 and
          prev["commit_generations"] == 4 + batch["groups"] and
          prev["pages_written"] == initial_writes,
          "preload or recovery accounting")
    check(batch["elapsed_ns"] > 0 and row["open_ns"] > 0 and
          row["elapsed_ns"] >= batch["elapsed_ns"] + seconds*10**9 + row["LOAD"]["drain_ns"],
          "trial duration")
    gets = rate*17//20
    check_replies(row, end, row["GET"]["samples"], seconds*gets, seconds*rate)
    windows(row)
    outcomes(row)
    widths(row)
    peaks = [w["peak_kib"] for w in row["windows"]]
    check(0 < row["STREAM"]["peak_per_lane"] <= 16384 and peaks == sorted(peaks) and peaks[0] > 0 and
          all(w["gets"] == gets for w in row["windows"]) and
          all(sum(w[k] for w in row["windows"]) == row["DISPATCH"][k]
              for k in ("blocked_ns", "other_ns")) and
          sum(w["late"] for w in row["windows"]) == sum(row["GET_LATE"][k] for k in
              ("combined", "both", "dispatch_only", "rtt_only")), "timing windows")
    events, _, digest = replay(row)
    check(events == row["model"] and digest == row["digest"], "reconstructed versions")
    check(len(row["written"]) == len(row["verify_writes"]) == 4 and
          all(size >= 0 and size % 4096 == 0 for size in row["written"] + row["verify_writes"]) and
          end["pages_read"] > prev["pages_read"] > 0 and (end["checkpoints"] > 0) == (trigger == 75) and
          sum(o["expiry_commits"] for o in end["owners"]) > 0, "storage activity")
    # INFO samples the running owners. A maintenance publication can
    # finish between that observation and killing the two processes.
    check(sum(row["written"]) >= 4096 * end["pages_written"] > 4096 * prev["pages_written"] and
          row["reopened"] >= end["commit_generations"], "recovery counters")
    for s, e, a, b, size in zip(sizes, events, prev["owners"], end["owners"], row["written"]):
        groups = 0 if restored else s["groups"]
        base_pages = 0 if restored else 1 + s["pages"]
        check(s["keys"] == a["keys"] == e["initial"] and a["async_commits"] == groups and
              not any(a[k] for k in a if k not in ("cpu", "keys", "async_commits")) and
              s["pages"] < (pages-7)*3//4, "owner preload")
        check(e["initial"] - e["expired"] <= b["keys"] <= e["initial"] and
              b["async_commits"] + b["joined_sets"] == groups + e["writes"] and
              b["storage_refusals"] == e["errors"] and b["key_limit_refusals"] == 0 and
              b["expiry_commits"] <= min(b["expiry_reads"], e["ttl"]) and
              size // 4096 >= base_pages + b["async_commits"] + b["expiry_commits"] +
              b["ring_async_commits"], "owner mutations")


def report(rows):
    check([r["plan"]["keys"] for r in rows] in ([16000, 1000000], [16000, 1000000] + [16000]*9),
          "missing or reordered trial")
    print("| INFO | Keys | GET p50 ms | GET p99 ms | GET p99.9 ms | SET p99 ms | Late GETs | Slow seconds | Peak backlog | Refused |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        validate(r)
        g, w = r["GET"], r["windows"]
        version = r.get("info_sampler", "publisher" if r.get("coherent_info") else "prior").title()
        print(f'| {version} | {sum(r["checked"]):,} | {g["p50_ns"]/1e6:.3f} | {g["p99_ns"]/1e6:.3f} | '
              f'{g["p999_ns"]/1e6:.3f} | {r["SET"]["p99_ns"]/1e6:.3f} | '
              f'{sum(x["late"] for x in w):,} | {sum(x["p99_ns"] >= 250000 for x in w)}/{len(w)} | '
              f'{max(x["backlog"] for x in w):,} | {r["CAPACITY"]["refused"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    report([json.loads(line) for line in cli.parse_args().data.read_text().splitlines()])
