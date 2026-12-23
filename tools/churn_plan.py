# SPDX-License-Identifier: BUSL-1.1
"""Replay the capacity workload offline and check each owner's scheduled writes."""
import argparse
import json
from pathlib import Path
import subprocess

from capacity_plan import check, parse
from live_schedule import Versions, turnover

MAX_RATE = 10_000_000


def validate(row, coverage):
    """Check the owner totals against the independent lane arithmetic."""
    for k in ("keys", "sets", "changed", "expired", "persistent"):
        check(len(row[k]) == len(row["keys"]) and all(type(n) is int and n >= 0 for n in row[k])
              and sum(row[k]) == coverage[k], f"wrong owner totals for {k}")
    for i, keys in enumerate(row["keys"]):
        check(row["expired"][i] <= row["changed"][i] <= min(keys, row["sets"][i])
              and row["persistent"][i] == keys - row["expired"][i], "invalid owner population")


def project(routes, owners, seconds, ttl_ms, binary, workers, *, rate=None, percent=75, pages=None):
    """A fixed rate, or the first multiple of 20 covering every owner's data span."""
    count = parse(routes)["count"]
    check(1 <= workers <= 128, "invalid worker count")
    check(0 <= ttl_ms <= 60_000, "invalid expiry")
    plan = turnover(count, 20 if rate is None else rate, seconds, routes, owners,
                    percent=percent, pages=pages)
    keys, needed = plan["keys_per_owner"], plan["sets_required_per_owner"]
    base = dict(first=plan["first"], count=count, seconds=seconds, ttl_ms=ttl_ms, owners=owners,
                pages_per_owner=plan["pages_per_owner"], ring_start_pct=percent,
                sets_required_per_owner=needed, aggregate_rate_floor=plan["rate_floor"])

    def advance(previous, target):
        start = previous["rate"] * seconds // 20 if previous else 0
        stop = target * seconds // 20
        args = [base["first"], count, workers, owners, start, stop]
        delta = json.loads(subprocess.check_output([binary, *map(str, args)]))
        check(isinstance(delta, list) and len(delta) == owners and
              all(isinstance(d, dict) and set(d) == {"sets", "changed", "expired_delta"}
                  and all(type(n) is int for n in d.values())
                  and 0 <= d["changed"] <= d["sets"] and abs(d["expired_delta"]) <= d["sets"]
                  for d in delta), "invalid replay counters")
        row = dict(rate=target, keys=keys)
        for k in ("sets", "changed", "expired"):
            field = "expired_delta" if k == "expired" else k
            row[k] = [(previous[k][i] if previous else 0) + d[field] for i, d in enumerate(delta)]
        if not ttl_ms:
            row["expired"] = [0] * owners
        row["persistent"] = [k - e for k, e in zip(keys, row["expired"])]
        validate(row, Versions(count, target * seconds).coverage(ttl_ms))
        row["covers_all_if_accepted"] = min(row["sets"]) >= needed
        return row

    if rate is not None:
        return dict(base, schedule=advance(None, rate))
    check(min(keys) > 0, "an empty owner can never turn over")
    check(plan["rate_floor"] <= MAX_RATE, "aggregate floor exceeds client rate limit")
    row = advance(None, plan["rate_floor"])
    if row["covers_all_if_accepted"]:
        return dict(base, minimum_rate=row["rate"], schedule=row)
    # A higher rate for the same duration extends the same ordered prefix.
    # Bracket the first passing rate, then only replay the new suffix from
    # the last known failure. TTL state can change in either direction.
    lo, hi, step = row, None, 20
    while hi is None or hi["rate"] - lo["rate"] > 20:
        check(lo["rate"] < MAX_RATE, "no turnover within client rate limit")
        if hi is None:
            target = min(MAX_RATE, lo["rate"] + step)
            step *= 2
        else:
            target = lo["rate"] + (hi["rate"] - lo["rate"]) // 40 * 20
        trial = advance(lo, target)
        if trial["covers_all_if_accepted"]:
            hi = trial
        else:
            lo = trial
    return dict(base, minimum_rate=hi["rate"], schedule=hi, preceding=lo, at_floor=row)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--routes", required=True, type=Path, help="route_counts JSON for the initial load")
    cli.add_argument("--replay", required=True, help="path to the churn_routes executable")
    cli.add_argument("--owners", required=True, type=int)
    cli.add_argument("--workers", type=int, default=4)
    cli.add_argument("--seconds", required=True, type=int)
    cli.add_argument("--ttl-ms", required=True, type=int)
    cli.add_argument("--ring-start-pct", type=int, default=75)
    cli.add_argument("--pages-per-owner", type=int)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rate", type=int)
    mode.add_argument("--minimum-rate", action="store_true", help="search within the client's rate limit")
    args = cli.parse_args()
    try:
        report = project(args.routes.read_bytes(), args.owners, args.seconds, args.ttl_ms,
                         args.replay, args.workers, rate=args.rate, percent=args.ring_start_pct,
                         pages=args.pages_per_owner)
        print(json.dumps(report, sort_keys=True))
    except (OSError, ValueError, subprocess.CalledProcessError) as e:
        cli.error(str(e))
