# SPDX-License-Identifier: BUSL-1.1
"""Replay durable mixed traffic and versioned overwrites with fixed and scaled cleaning."""
import argparse
import json
from pathlib import Path

from allocator_report import validate
from durable_report import check
from fill_report import read

ARMS = ("fixed-1", "scaled-1", "scaled-2", "fixed-2")
MIXED = [f"prefix-{mix}-{arm}" for mix in ("uniform", "skew") for arm in ARMS]
BURST = [f"prefix-burst-{runtime}-{arm}" for runtime in ("native", "seastar") for arm in ARMS]
PAGES = [name.replace("-burst-", "-mixed-") for name in BURST]
WIDTH = [f"prefix-width-{runtime}-{arm}" for runtime in ("native", "seastar") for arm in
         ("fixed-1", "scaled-1", "both-1", "low-1", "low-2", "both-2", "scaled-2", "fixed-2")]
MID = [f"prefix-width-{runtime}-{arm}" for runtime in ("native", "seastar")
       for arm in ("mid-1", "lead-1", "lead-2", "mid-2")]
PACK_ARMS = ("single-1", "packed-1", "packed-2", "single-2")
PACK = [f"prefix-width-{runtime}-{arm}" for runtime in ("native", "seastar") for arm in PACK_ARMS]


def packing(m, policy):
    if policy not in ("single", "packed"):
        return 0
    packed = policy == "packed"
    saved = m["ring_packed_pages_saved"]
    # Only the 567 one-page keys can merge into another extent on this
    # workload. They never change, so no successful merge can be undone.
    check(m["pack_reclaim"] == int(packed) and 0 <= saved <= 567 and
          bool(saved) == packed, "unexpected packing")
    return saved


def counters(o, scaled):
    early, extra = o["ring_early_slices"], o["ring_extra_slices"]
    base = o["ring_async_commits"] - extra
    check(base > 0 and 0 <= early <= extra <= 16 * base and early <= 4 * base and
          0 <= 16 * o["ring_limit_hits"] <= extra - early, "unbounded reclaim")
    check(0 <= o["ring_scaled_slices"] <= early and (scaled or not o["ring_scaled_slices"]),
          "unexpected scaled work")
    check(o["key_limit_refusals"] == 0 and 0 <= o["ring_paced_groups"] <= o["async_commits"] and
          0 < o["ring_async_extents"] <= 4 * o["ring_async_commits"], "owner counts")


def mixed(rows):
    check([r["case"] for r in rows] == MIXED, "unexpected mixed trial order")
    print("| Run | Early | Scaled | At reserve | Limit hits | Refused | GET p99 µs | GET p99.9 ms | SET p99 µs | In 12 s | Written pages |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        validate(r)
        m = r["info"]
        scaled = "-scaled-" in r["case"]
        check(m["scale_reclaim"] == int(scaled), "wrong policy")
        owners = m["owners"]
        for o in owners:
            counters(o, scaled)
            check("ring_inline_gets" in o, "missing inline responses")

        def total(k):
            return sum(o["ring_"+k] for o in owners)

        commits = m["commit_generations"]
        check(total("async_commits") == m["checkpoints"] and
              commits + 3 * (4608 + r["SET"]["samples"] + total("async_extents")) ==
              m["pages_written"], "page balance")
        early = total("early_slices")
        print(f"| {r['case'][7:]} | {early:,} | {total('scaled_slices'):,} | "
              f"{total('extra_slices')-early:,} | {total('limit_hits'):,} | "
              f"{m['storage_refusals']:,} | {r['GET']['p99_ns']/1000:,.1f} | "
              f"{r['GET']['p999_ns']/1e6:.2f} | {r['SET']['p99_ns']/1000:,.1f} | "
              f"{r['LOAD']['in_window']:,} | {m['pages_written']:,} |")


def burst(rows, *, order=BURST):
    check([r["case"] for r in rows] == order, "unexpected burst trial order")
    count = 1149 if order == BURST else 1716
    # Length includes the 20-byte header and CRC. Each initial SET seals
    # one extent. The burst still rewrites only the 16 largest records.
    initial_bytes = 1149 * 8468 if order == BURST else (
        16 * 8468 + 567 * (8+1024+20) + 567 * (64+4096+20) + 566 * 8468)
    if order == BURST:
        print("| Run | Accepted | Refused | Early | Scaled | At reserve | Limit hits | Joined SETs | Cleaning commits | Recovered |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    else:
        print("| Run | Trigger | Accepted | Refused | Limit hits | Joined SETs | Pages relocated | Pages written | Recovered |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        m = r["info"]
        _, _, runtime, policy, rep = r["case"].split("-")
        scaled = policy in ("scaled", "both", "lead", "single", "packed")
        trigger = 93 if order in (MID, PACK) else 90 if policy in ("low", "both") else 94
        expected = dict(durability="durable", ring=1, keys=count, cache_mib=0, async_reclaim=1,
                        group_sets=8, pace_groups=1, scale_reclaim=int(scaled), ring_start_pct=trigger,
                        rejected_commands=0, expiry_budget=8, async_expiry=1)
        check(all(m[k] == v for k, v in expected.items()) and r["pages"] == 4096 and
              r["seastar"] == int("seastar" in r["case"]) and r["checked"] == count,
              "burst layout or runtime")
        counters(m, scaled)
        errors = [tuple(pair) for pair in r["refused"]]
        check(all(0 <= lane < 16 and 1 <= v <= 20 for lane, v in errors) and
              len(set(errors)) == len(errors) == m["storage_refusals"], "invalid refusals")
        check(r["latest"] == [max(v for v in range(21) if (lane, v) not in errors)
                              for lane in range(16)], "stale version")
        accepted = 320 - len(errors)
        gen = m["commit_generations"]
        moved, extents = m["ring_relocated_pages"], m["ring_async_extents"]
        check(count + accepted == m["async_commits"] + m["joined_sets"] and
              initial_bytes + accepted * 8468 == m["logical_bytes"] and m["ring_wraps"] > 0 and
              m["checkpoints"] == m["ring_async_commits"] and
              gen == 1 + m["async_commits"] + m["checkpoints"] and r["reopened"] >= gen and
              extents <= moved <= 3 * extents and (order != BURST or moved == 3 * extents) and
              m["pages_written"] == gen + 3447 + 3 * accepted + moved,
              "burst publication balance")
        saved = packing(m, policy)
        if order in (WIDTH, MID, PACK) or "initial_extents" in r:
            # More slices may finish between INFO and the kill, including
            # additional merges. Reopen never enables packing.
            lower = count - 567 if saved else count
            check(r["initial_extents"] == count and r["initial_pages"] == 3447 and
                  lower <= r["recovered_extents"] <= count + accepted - saved, "extent accounting")
        if order != BURST:
            name = policy if order == PACK else ("scaled" if scaled else "fixed")
            print(f"| {runtime}-{name}-{rep} | {trigger}% | {accepted} | {len(errors)} | "
                  f"{m['ring_limit_hits']} | {m['joined_sets']} | {moved:,} | "
                  f"{m['pages_written']:,} | {r['checked']:,} |")
            continue
        early = m["ring_early_slices"]
        print(f"| {r['case'][13:]} | {320-len(errors)} | {len(errors)} | {early} | "
              f"{m['ring_scaled_slices']} | {m['ring_extra_slices']-early} | "
              f"{m['ring_limit_hits']} | {m['joined_sets']} | {m['checkpoints']} | {r['checked']:,} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--burst", dest="order", action="store_const", const=BURST)
    modes.add_argument("--pages", dest="order", action="store_const", const=PAGES)
    modes.add_argument("--width", dest="order", action="store_const", const=WIDTH)
    modes.add_argument("--middle", dest="order", action="store_const", const=MID)
    modes.add_argument("--pack", dest="order", action="store_const", const=PACK)
    parser.add_argument("--save", type=Path)
    args = parser.parse_args()
    if args.source.is_file():
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    elif args.order:
        rows = [json.loads((args.source / name / "result").read_text()) for name in args.order]
    else:
        rows = [read(args.source / name) for name in MIXED]
    if args.order:
        burst(rows, order=args.order)
    else:
        mixed(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":"))+"\n" for r in rows))
