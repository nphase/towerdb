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


def burst(rows):
    check([r["case"] for r in rows] == BURST, "unexpected burst trial order")
    print("| Run | Accepted | Refused | Early | Scaled | At reserve | Limit hits | Joined SETs | Cleaning commits | Recovered |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        m = r["info"]
        scaled = "-scaled-" in r["case"]
        expected = dict(durability="durable", ring=1, keys=1149, cache_mib=0, async_reclaim=1,
                        group_sets=8, pace_groups=1, scale_reclaim=int(scaled), ring_start_pct=94,
                        rejected_commands=0, expiry_budget=8, async_expiry=1)
        check(all(m[k] == v for k, v in expected.items()) and r["pages"] == 4096 and
              r["seastar"] == int("seastar" in r["case"]) and r["checked"] == 1149,
              "burst layout or runtime")
        counters(m, scaled)
        errors = [tuple(pair) for pair in r["refused"]]
        check(all(0 <= lane < 16 and 1 <= v <= 20 for lane, v in errors) and
              len(set(errors)) == len(errors) == m["storage_refusals"], "invalid refusals")
        check(r["latest"] == [max(v for v in range(21) if (lane, v) not in errors)
                              for lane in range(16)], "stale version")
        written = 1149 + 320 - len(errors)
        gen = m["commit_generations"]
        check(written == m["async_commits"] + m["joined_sets"] and
              written * 8468 == m["logical_bytes"] and m["ring_wraps"] > 0 and
              m["checkpoints"] == m["ring_async_commits"] and
              gen == 1 + m["async_commits"] + m["checkpoints"] and r["reopened"] >= gen and
              m["ring_relocated_pages"] == 3 * m["ring_async_extents"] and
              m["pages_written"] == gen + 3 * written + m["ring_relocated_pages"],
              "burst publication balance")
        early = m["ring_early_slices"]
        print(f"| {r['case'][13:]} | {320-len(errors)} | {len(errors)} | {early} | "
              f"{m['ring_scaled_slices']} | {m['ring_extra_slices']-early} | "
              f"{m['ring_limit_hits']} | {m['joined_sets']} | {m['checkpoints']} | {r['checked']:,} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--burst", action="store_true")
    parser.add_argument("--save", type=Path)
    args = parser.parse_args()
    if args.source.is_file():
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    elif args.burst:
        rows = [json.loads((args.source / name / "result").read_text()) for name in BURST]
    else:
        rows = [read(args.source / name) for name in MIXED]
    (burst if args.burst else mixed)(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":"))+"\n" for r in rows))
