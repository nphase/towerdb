# SPDX-License-Identifier: BUSL-1.1
"""Reconcile scheduled reads, per-writer acknowledgments and cleaning cost."""
import argparse
import json
from pathlib import Path

from dispatch_report import windows
from durable_report import check
from fill_report import check_replies, read
from prefix_report import PACK_ARMS, counters, packing

BASE = ("fixed-1", "scaled-1", "both-1", "low-1", "low-2", "both-2", "scaled-2", "fixed-2")
MIDDLE = ("mid-1", "lead-1", "lead-2", "mid-2")
TRIGGER = {"fixed": 94, "scaled": 94, "low": 90, "both": 90, "mid": 93, "lead": 93,
           "single": 93, "packed": 93}
COUNT = 1716
PRELOAD_BYTES = 16 * 8468 + 567 * (8+1024+20) + 567 * (64+4096+20) + 566 * 8468


def order(rate, arms):
    return [f"prefix-reads-{runtime}-{arm[:-2]}-{rate}-{arm[-1]}"
            for runtime in ("native", "seastar") for arm in arms]


def ledger(row, refused):
    # Independently enumerate the three single-writer streams. The payload
    # stores one plus the absolute slot. Zero is the original version.
    latest = {f"k{k}": 0 for k in range(16)}
    remaining = dict(row["REFUSED_SLOTS"])
    check(len(remaining) == refused, "missing refusals")
    rate = row["plan"]["rate"]
    for second, window in enumerate(row["windows"]):
        failures = 0
        for lane, keys in zip((0, 7, 14), (range(0, 16, 3), range(1, 16, 3), range(2, 16, 3))):
            for slot in range(second * rate + lane, (second + 1) * rate, 20):
                if f"s{slot}" in remaining:
                    check(remaining.pop(f"s{slot}") == 1, "invalid refusal")
                    failures += 1
                else:
                    latest[f"k{keys[slot // 20 % len(keys)]}"] = slot + 1
        check(window["refused"] == failures and window["gets"] == 17 * (rate // 20),
              "wrong mix or shifted refusal")
    check(not remaining and latest == row["VERSIONS"], "unexpected refusal or stale update")


def widths(row):
    counts = []
    totals = dict(dispatch_ns=0, rtt_ns=0, elapsed_ns=0)
    peaks = []
    for width in (1024, 4096, 8192):
        name = f"GET_{width}"
        g, t = row[name], row[name + "_SUM"]
        check(0 < g["p50_ns"] <= g["p99_ns"] <= g["p999_ns"] <= g["p9999_ns"] <= g["max_ns"]
              and 0 <= max(g["dispatch_p99_ns"], g["rtt_p99_ns"]) <= g["p99_ns"]
              and min(t.values()) >= 0 and t["dispatch_ns"] + t["rtt_ns"] == t["elapsed_ns"]
              and 0 < t["elapsed_ns"] <= g["samples"] * g["max_ns"], "width latency")
        counts.append(g["samples"])
        peaks.append(g["max_ns"])
        for k in totals:
            totals[k] += t[k]
    check(totals == row["GET_SUM"] and sum(counts) == row["GET"]["samples"]
          and max(peaks) == row["GET"]["max_ns"], "width totals")
    return counts


def validate(row):
    _, _, runtime, policy, rate, _ = row["case"].split("-")
    rate = int(rate)
    scaled = policy in ("scaled", "both", "lead", "single", "packed")
    plan = dict(keys=COUNT, clients=20, rate=rate, seconds=12, windows=1, poll_workers=2,
                mixed_records=1, write_keys=16, max_value_bytes=8192, max_key_bytes=256, capacity=1)
    check(row["plan"] == plan and row["seastar"] == int(runtime == "seastar") and
          row["checked"] == COUNT and row["start_ns"] > 0 and row["client_cpu_ns"] > 0 and
          row["ticks"] > 0 and row["hz"] > 0 and
          row["elapsed_ns"] >= 12*10**9 + row["LOAD"]["drain_ns"], "wrong client or runtime")
    m = row["info"]
    expected = dict(durability="durable", ring=1, keys=COUNT, cache_mib=0, async_reclaim=1,
                    group_sets=8, pace_groups=1, scale_reclaim=int(scaled), ring_start_pct=TRIGGER[policy],
                    rejected_commands=0, expiry_budget=8, async_expiry=1, read_depth=8, async_writes=1,
                    async_probes=1, coalesce_reclaim=1, work_budgets=1, queued_commit_gets=1,
                    checkpoint_bank_pages=4094)
    check(all(m[k] == v for k, v in expected.items()), "server settings")
    counters(m, scaled)
    offered = rate * 12
    gets = m["async_gets"] + m["ring_inline_gets"]
    writes, refused = check_replies(row, m, gets, 17 * (offered // 20), offered)
    windows(row)
    ledger(row, refused)
    d = row["DISPATCH"]
    check(not d["after_set"] and all(sum(w[k] for w in row["windows"]) == d[k] for k in
                                    ("blocked_ns", "other_ns")), "unexpected socket dependency")
    moved, extents = m["ring_relocated_pages"], m["ring_async_extents"]
    gen = m["commit_generations"]
    saved = packing(m, policy)
    check(m["ring_extents"] == COUNT + writes + extents - m["ring_scanned_extents"],
          "source and destination extent counts")
    floor = COUNT - saved
    check(writes + COUNT == m["async_commits"] + m["joined_sets"] and
          PRELOAD_BYTES + 8468 * writes == m["logical_bytes"] and m["ring_wraps"] > 0 and
          gen == 1 + m["async_commits"] + m["checkpoints"] and row["reopened"] >= gen and
          m["checkpoints"] == m["ring_async_commits"] and extents <= moved <= 3 * extents and
          m["pages_written"] == gen + 3447 + 3 * writes + moved and
          (COUNT - 567 if saved else COUNT) <= row["recovered_extents"] <= floor + writes and
          floor <= m["ring_extents"] <= m["checkpoint_active_pages"] <= 4094 and
          0 <= m["ring_inline_gets"] <= m["ring_gets_completed"] <= m["ring_gets_during_reclaim"] <= gets
          and 0 <= m["ring_queued_commit_gets"] <= gets, "publication or read accounting")
    return widths(row)


def report(rows, rate=16000, arms=BASE):
    check([r["case"] for r in rows] == order(rate, arms), "missing or reordered run")
    counts = None
    print("| Run | Trigger | Refused | GET p99 µs | GET p99.9 ms | SET p99 µs | Seconds over budget | Pages moved | Pages written |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        current = validate(r)
        check(counts in (None, current), "unpaired reads")
        counts = current
        m, g = r["info"], r["GET"]
        _, _, runtime, _, _, rep = r["case"].split("-")
        name = "scaled" if m["scale_reclaim"] else "fixed"
        if arms == PACK_ARMS:
            name = "packed" if m["pack_reclaim"] else "single"
        slow = sum(w["p99_ns"] >= 250000 for w in r["windows"])
        print(f"| {runtime}-{name}-{rep} | {m['ring_start_pct']}% | {m['storage_refusals']:,} | "
              f"{g['p99_ns']/1000:,.1f} | {g['p999_ns']/1e6:,.2f} | {r['SET']['p99_ns']/1000:,.1f} | "
              f"{slow} | {m['ring_relocated_pages']:,} | {m['pages_written']:,} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--middle", action="store_true")
    modes.add_argument("--pack", action="store_true")
    parser.add_argument("--rate", type=int, choices=(4000, 16000), default=16000)
    parser.add_argument("--save", type=Path)
    args = parser.parse_args()
    arms = PACK_ARMS if args.pack else MIDDLE if args.middle else BASE
    if args.source.is_file():
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    else:
        rows = [read(args.source / case) for case in order(args.rate, arms)]
    report(rows, args.rate, arms)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":"))+"\n" for r in rows))
