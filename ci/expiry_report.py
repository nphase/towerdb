# SPDX-License-Identifier: BUSL-1.1
"""Cross-check expiry, owner occupancy, foreground traffic and crash recovery."""
import argparse
import json
from pathlib import Path

from dispatch_report import windows
from durable_report import check
from fill_report import read

NSEC = 10**9
ORDER = ([f"expiry-native-4-{budget}-{rep}" for rep, budgets in
          ((1, (0, 1, 8, 32)), (2, (32, 8, 1, 0))) for budget in budgets] +
         [f"expiry-{engine}-1-{budget}-1" for engine in ("native", "seastar") for budget in (0, 8)])


def validate(r):
    check(r["case"] in ORDER, "unexpected trial")
    _, runtime, width, budget, _ = r["case"].split("-")
    n = int(width)
    check(r["owners"] == n and r["runtime"] == runtime and r["budget"] == int(budget) and
          r["limit"] * n == 16384 and r["recovered"] == 16384 and r["absent"] == 1080 and
          r["fixed"] == ([2996, 2973, 3069, 2962] if n == 4 else [12000]), "capacity")
    check(r["plan"] == dict(keys=12000, value_bytes=8192, clients=16, rate=16000, seconds=12,
                            capacity=1, key_bytes=256, windows=1, poll_workers=2), "load plan")
    load, cap, end = r["LOAD"], r["CAPACITY"], r["final"]
    check(load["completed"] == cap["offered"] == 192000 and
          cap["refused"] == cap["refused_in_window"] == r["REFUSED"]["samples"] ==
          end["storage_refusals"] == end["rejected_commands"] == 0 and
          0 <= load["in_window"] <= 192000 and load["drain_ns"] >= 0 and
          (load["in_window"] == 192000) == (load["drain_ns"] == 0), "foreground completion")
    for op, count in (("GET", 163122), ("SET", 28878)):
        m, times = r[op], r[op + "_SUM"]
        check(m["samples"] == count and 0 < m["p50_ns"] <= m["p99_ns"] <= m["p999_ns"] <=
              m["p9999_ns"] <= m["max_ns"] and
              times["elapsed_ns"] == times["dispatch_ns"] + times["rtt_ns"] and
              0 < times["elapsed_ns"] <= count * m["max_ns"], "client accounting")
    windows(r)
    for w in r["windows"]:
        check((w["second"]-1)*NSEC <= w["peak_due_ns"] < w["second"]*NSEC and
              w["peak_due_ns"] <= w["peak_sent_ns"] < w["peak_end_ns"] and
              w["peak_end_ns"] - w["peak_sent_ns"] >= w["rtt_p99_ns"] and
              w["peak_end_ns"] <= 12*NSEC + load["drain_ns"], "window clock")

    # Original population, three PEXPIRE and replacement batches, the
    # client's repeated preload and timed SETs. Only explicit tombstones
    # add logical bytes. Cleaner retirement at the head does not.
    tombstones, extra = divmod(end["logical_bytes"] - (16384+6*360+12000+28878)*8468, 276)
    check(end["keys"] == 16384 and not extra and 360 <= tombstones <= 1080, "logical writes")
    skew = [256, 64, 32, 8] if n == 4 else [360]
    check([t["name"] for t in r["turns"]] == ["quiet", "even", "skew"], "expiry turns")
    previous = None
    for t, counts in zip(r["turns"], (skew, [360//n]*n, skew[::-1])):
        start, stop = t["target_ns"], t["finish_ns"]
        check(t["counts"] == counts and t["first"] == t["history"][0][1] and
              0 < t["latest_ns"] + 2_000_000 <= t["first_ns"] <= t["history"][0][0] and
              len(t["miss_ns"]) == 360 and min(t["miss_ns"]) > 0 and
              sum(t["miss_ns"]) <= stop-start-t["first_ns"], "miss observations")
        check(0 < start < stop and (previous is None or previous <= start-500_000_000) and
              (stop < r["start_ns"] if t["name"] == "quiet" else
               r["start_ns"] <= start-500_000_000 < stop <= r["start_ns"] + 12*NSEC),
              "burst outside its load interval")
        previous = stop
        check(0 <= t["interleaves"] <= t["checkpoints"] + n and
              (int(budget) or not t["interleaves"]) and
              (t["checkpoints"] > 0) == (t["name"] != "quiet") and
              min(t["pages_read"], t["pages_written"]) > 0, "cleaner progress")
        left, offset = counts, 0
        released = [None] * n
        for elapsed, sample in t["history"]:
            check(offset < elapsed <= stop-start and len(sample) == n and
                  all(0 <= a <= b for a, b in zip(sample, left)) and
                  (not offset or sample != left), "non-monotone occupancy")
            for j, count in enumerate(sample):
                if not count and released[j] is None:
                    released[j] = elapsed
            left, offset = sample, elapsed
        check(not any(left) and released == t["released_ns"], "incomplete expiry")
    for field in ("checkpoints", "pages_read", "pages_written"):
        check(sum(t[field] for t in r["turns"]) <= end[field], "owner totals")


def report(rows):
    check([r["case"] for r in rows] == ORDER, "missing or misordered run")
    print("| Case | Quiet ms | Even ms | Skew ms | Even misses µs | Skew misses µs | "
          "Interleaved slices | Cleaner publications |")
    print("|---|" + "---:|" * 7)
    for r in rows:
        validate(r)
        turns = r["turns"]
        times = " | ".join(f"{max(t['released_ns'])/1e6:,.1f}" for t in turns)
        misses = " | ".join(f"{sorted(t['miss_ns'])[356]/1e3:,.1f}" for t in turns[1:])
        print(f"| {r['case'][7:]} | {times} | {misses} | "
              f"{sum(t['interleaves'] for t in turns):,} | {sum(t['checkpoints'] for t in turns):,} |")
    print()
    print("| Case | GET P99 µs | GET P99.9 µs | SET P99 µs | Seconds under 250 µs | "
          "End backlog | Pages written | Tombstones |")
    print("|---|" + "---:|" * 7)
    for r in rows:
        end = r["final"]
        tombstones = (end["logical_bytes"] - (16384+6*360+12000+28878)*8468)//276
        print(f"| {r['case'][7:]} | {r['GET']['p99_ns']/1e3:,.1f} | {r['GET']['p999_ns']/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {sum(w['p99_ns'] < 250000 for w in r['windows'])}/12 | "
              f"{r['windows'][-1]['backlog']:,} | {end['pages_written']:,} | {tombstones:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([read(args.input / name) for name in ORDER] if args.input.is_dir()
            else list(map(json.loads, args.input.read_text().splitlines())))
    report(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
