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
REUSE = [name.replace("expiry-", "expiry100-") for name in ORDER]
PAIRS = [f"expiry{policy}-{variant}-{rep}"
         for variant in ("native-4-8", "native-4-1", "native-1-8", "seastar-1-8")
         for policy, rep in (("wait", 1), ("io", 1), ("io", 2), ("wait", 2))]
DELAY = [f"expirehold-{runtime}-{mode}" for runtime in ("native", "seastar")
         for mode in ("wait-1", "io-1", "io-2", "wait-2")]
COUNTERS = ("expiry_reads", "expiry_commits", "gets_during_expiry_reads", "gets_during_expiry_commit")


def validate_overlap(row, tombstones):
    async_io = row["case"].startswith("expiryio-")
    if row["case"] in PAIRS:
        check(row["async_expiry"] == int(async_io), "wrong expiry option")
    else:
        check("async_expiry" not in row, "unexpected expiry option")
    end, turns, n = row["final"], row["turns"], row["owners"]
    for phase in [end, *turns]:
        if not async_io:
            check(not set(COUNTERS).intersection(phase), "async counters in baseline")
            continue
        check(all(len(phase[k]) == n and all(type(x) is int and x >= 0 for x in phase[k])
                  for k in COUNTERS), "bad expiry counters")
        check(all(c <= r for r, c in zip(phase["expiry_reads"], phase["expiry_commits"])),
              "commit without candidate")
    if async_io:
        for k in COUNTERS:
            check(end[k] == [sum(t[k][i] for t in turns) for i in range(n)], "expiry total")
        commits = sum(end["expiry_commits"])
        check(commits <= tombstones <= commits * row["budget"] and
              tombstones <= sum(end["expiry_reads"]) <= end["pages_read"], "expiry accounting")
        check(sum(end[k][i] for k in COUNTERS[2:] for i in range(n)) <= 163122 + 1080,
              "GET overlap exceeds all requests")


def validate_attempts(t):
    # A refused slot was still held at the last observation before the
    # first batch. Every accepted ID occupies a slot after the last batch.
    check({"attempts", "refused", "owner_refusals"} <= t.keys() and
          len(t["attempts"]) == 12, "replacement batches")
    total = 0
    last = max(100_000_000, t["first_ns"] + sum(t["miss_ns"]))
    for index, (start, end, failed) in enumerate(t["attempts"]):
        size = 8 if index == 11 else 32
        check(last <= start < end <= t["finish_ns"] - t["target_ns"] and
              type(failed) is int and 0 <= failed <= size, "replacement timing or count")
        last = end
        total += failed
    check(total == sum(t["refused"]) and t["refused"] == t["owner_refusals"] and
          len(t["refused"]) == len(t["counts"]), "owner refusals")
    first = t["attempts"][0][0]
    check(all(stamp <= first or last <= stamp for stamp, _ in t["history"]),
          "unexpected sample inside replacement pipelines")
    prior = [left for stamp, left in t["history"] if stamp <= first]
    check(prior and all(type(f) is int and 0 <= f <= max_left
                        for f, max_left in zip(t["refused"], prior[-1])), "refused free slot")
    check(all(0 <= left <= f for stamp, sample in t["history"] if stamp >= last
              for left, f in zip(sample, t["refused"])), "retained after attempt")
    return total


def validate(r):
    scheduled = r["case"] in REUSE or r["case"] in PAIRS
    check(scheduled or r["case"] in ORDER, "unexpected trial")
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
          end["rejected_commands"] == 0 and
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
    failed = 0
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
        # Only the scheduled run counts the first replacement writes here.
        # Those writes can start a cleaning lap even during the quiet burst.
        check(t["checkpoints"] >= 0 and 0 <= t["interleaves"] <= t["checkpoints"] + n and
              (int(budget) or not t["interleaves"]) and
              (scheduled or t["name"] != "quiet" or t["checkpoints"] == 0) and
              (t["name"] == "quiet" or t["checkpoints"] > 0) and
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
        if scheduled:
            failed += validate_attempts(t)
        else:
            check(not {"attempts", "refused", "owner_refusals"}.intersection(t), "mixed schedule")
    check(end["storage_refusals"] == failed, "first attempt refusals")
    validate_overlap(r, tombstones)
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


def reuse_report(rows):
    check([r["case"] for r in rows] == REUSE, "missing or misordered run")
    print("| Case | Quiet refused | Even refused | Skew refused | First batch start ms | "
          "Last batch end ms | GET P99 µs | GET P99.9 µs | SET P99 µs | Pages written |")
    print("|---|" + "---:|" * 9)
    for r in rows:
        validate(r)
        turns = r["turns"]
        counts = " | ".join(str(sum(t["refused"])) for t in turns)
        def interval(index, pos):
            times = [t["attempts"][index][pos] / 1e6 for t in turns]
            return f"{min(times):.1f}–{max(times):.1f}"
        print(f"| {r['case'][10:]} | {counts} | {interval(0, 0)} | {interval(-1, 1)} | "
              f"{r['GET']['p99_ns']/1e3:,.1f} | {r['GET']['p999_ns']/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {r['final']['pages_written']:,} |")


def paired_report(rows):
    check([r["case"] for r in rows] == PAIRS, "missing or misordered run")
    print("| Case | GET P99 µs | GET P99.9 µs | SET P99 µs | Even miss P99 µs | "
          "Skew miss P99 µs | Refused | End backlog | Drain ms | Pages written |")
    print("|---|" + "---:|" * 9)
    for r in rows:
        validate(r)
        misses = " | ".join(f"{sorted(t['miss_ns'])[356]/1e3:,.1f}" for t in r["turns"][1:])
        print(f"| {r['case'][6:]} | {r['GET']['p99_ns']/1e3:,.1f} | {r['GET']['p999_ns']/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {misses} | {r['final']['storage_refusals']:,} | "
              f"{r['windows'][-1]['backlog']:,} | {r['LOAD']['drain_ns']/1e6:,.2f} | "
              f"{r['final']['pages_written']:,} |")
    print()
    print("| Case | Even GET P99 µs | Skew GET P99 µs | Worst second | "
          "GET P99 µs | Dispatch P99 µs | Round trip P99 µs |")
    print("|---|" + "---:|" * 6)
    for r in rows:
        bursts = []
        for t in r["turns"][1:]:
            second = (t["target_ns"] - r["start_ns"]) // NSEC
            bursts.append(r["windows"][second]["p99_ns"])
        worst = max(r["windows"], key=lambda w: w["p99_ns"])
        print(f"| {r['case'][6:]} | {bursts[0]/1e3:,.1f} | {bursts[1]/1e3:,.1f} | "
              f"{worst['second']} | {worst['p99_ns']/1e3:,.1f} | "
              f"{worst['dispatch_p99_ns']/1e3:,.1f} | {worst['rtt_p99_ns']/1e3:,.1f} |")
    print()
    print("| Async case | Candidate reads | Commits | GETs during reads | GETs during commit | "
          "First batch ms | Last reply ms |")
    print("|---|" + "---:|" * 6)
    for r in rows:
        if not r["async_expiry"]:
            continue
        metrics = " | ".join(f"{sum(r['final'][k]):,}" for k in COUNTERS)
        first = [t["attempts"][0][0]/1e6 for t in r["turns"]]
        last = [t["attempts"][-1][1]/1e6 for t in r["turns"]]
        print(f"| {r['case'][9:]} | {metrics} | {min(first):.1f}–{max(first):.1f} | "
              f"{min(last):.1f}–{max(last):.1f} |")


def delay_report(rows):
    check([r["case"] for r in rows] == DELAY, "missing or misordered delay trial")
    print("| Case | Miss sent after target ms | Miss round trip ms | Cold GET ms | "
          "GETs during reads | Verified on restart |")
    print("|---|" + "---:|" * 5)
    for r in rows:
        mode = int("-io-" in r["case"])
        check(r["async_expiry"] == mode and r["expired"] == 8 and r["checked"] == 9 and
              r["pages_read"] == 27 and r["reads"] == 8 * mode and r["commits"] == mode and
              0 <= r["concurrent"] <= 2 * mode, "expiry data or recovery")
        check(0 <= r["latest_ns"] <= r["sent_ns"] - 2000000 and r["sent_ns"] >= 20000000 and
              r["miss_ns"] > 0 and r["hit_ns"] >= 50000000, "expiry delay clock")
        print(f"| {r['case'][11:]} | {r['sent_ns']/1e6:.3f} | {r['miss_ns']/1e6:.3f} | "
              f"{r['hit_ns']/1e6:.3f} | {r['concurrent']} | {r['checked']} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    modes = cli.add_mutually_exclusive_group()
    modes.add_argument("--reuse", action="store_true", help="check the 100 ms replacement schedule")
    modes.add_argument("--paired", action="store_true", help="compare async and sync expiry")
    modes.add_argument("--delay", action="store_true", help="check the 50 ms delayed target")
    args = cli.parse_args()
    order, show = ORDER, report
    if args.reuse:
        order, show = REUSE, reuse_report
    elif args.paired:
        order, show = PAIRS, paired_report
    elif args.delay:
        order, show = DELAY, delay_report
    if args.input.is_dir():
        if args.delay:
            rows = [json.loads((args.input / name / "result").read_text()) for name in order]
        else:
            rows = [read(args.input / name) for name in order]
    else:
        rows = list(map(json.loads, args.input.read_text().splitlines()))
    show(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
