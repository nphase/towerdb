# SPDX-License-Identifier: BUSL-1.1
"""Split late arrivals on the client clock, including the previous verified reply."""
import argparse
import json
from pathlib import Path

from durable_report import check
from fill_report import read
from watch_report import match, report_clocks, validate_clocks
from wide_report import CLIENT_SUITES, WINDOW_SUITES, order, report as wide_report, validate as wide_validate

TARGET = 250_000
PHASES = ("blocked", "prepare", "timer", "visit", "send", "rtt")


def split(target, previous, prepared, awake, sent, finish, lead, poll):
    """Charge only time after scheduled arrival. Early preparation is free."""
    check((previous is None or previous <= prepared) and
          prepared <= awake <= sent <= finish and sent >= target, "client clock order")
    check(not poll or awake == sent, "poll dispatch")
    ready = max(target, previous) if previous is not None else target
    built, resumed = max(target, prepared), max(target, awake)
    # A call to sleep_until with an already elapsed deadline need not sleep.
    armed = not poll and prepared < target - lead
    wait = resumed - built
    return (ready - target, built - ready, wait if armed else 0,
            0 if armed else wait, sent - resumed, finish - sent), armed


def percentile(values, rank):
    # Reconstruct the upper edge used by tower::Histogram from sorted samples.
    if not values:
        return 0
    v = values[(len(values) * rank + 9999) // 10000 - 1]
    shift = max(0, v.bit_length() - 10)
    return min(values[-1], v | ((1 << shift) - 1))


def inspect(lines, row):
    plan = row["plan"]
    width, rate, deadline = plan["clients"], plan["rate"], plan["seconds"] * 10**9
    check(plan["trace_dispatch"] == 1, "missing timing plan")
    poll = bool(plan.get("poll_workers"))
    lead = plan.get("spin_us", 60) * 1000
    last = [None] * width
    numeric = {op: ([], [], []) for op in ("GET", "SET", "REFUSED")}
    groups = {name: dict(samples=0, armed=0, after_get=0, after_set=0, **dict.fromkeys(PHASES, 0))
              for name in ("all", "late")}
    j = good = refused = latest = 0
    for line in lines:
        if not line.startswith("TIMING "):
            continue
        _, lane, seq, op, *stamps = line.split()
        i = j % width
        check((int(lane), int(seq)) == (i+1, j//width) and op in numeric, "wrong lane or operation")
        target, prepared, awake, sent, finish = map(int, stamps)
        check(target == j * 10**9 // rate, "wrong arrival")
        previous, previous_op = last[i] if last[i] else (None, None)
        parts, armed = split(target, previous, prepared, awake, sent, finish, lead, poll)
        last[i] = finish, op
        latest = max(latest, finish)
        if finish <= deadline:
            if op == "REFUSED":
                refused += 1
            else:
                good += 1
        elapsed = finish - target
        check(sum(parts) == elapsed, "incomplete dispatch")
        for bucket, n in zip(numeric[op], (sent - target, finish - sent, elapsed)):
            bucket.append(n)
        if op == "GET":
            for name in ("all", "late") if elapsed >= TARGET else ("all",):
                total = groups[name]
                total["samples"] += 1
                total["armed"] += armed
                if parts[0]:
                    total["after_get" if previous_op == "GET" else "after_set"] += 1
                for field, n in zip(PHASES, parts):
                    total[field] += n
        j += 1
    check(j == rate * plan["seconds"] and row["LOAD"]["in_window"] == good and
          row["CAPACITY"]["refused_in_window"] == refused and
          row["LOAD"]["drain_ns"] == max(0, latest - deadline), "incomplete client history")
    for op, (dispatch, rtt, elapsed) in numeric.items():
        stats = row[op]
        check(len(elapsed) == stats["samples"] and max(elapsed, default=0) == stats["max_ns"],
              "sample count or maximum")
        for field, values in zip(("dispatch", "rtt", "elapsed"), (dispatch, rtt, elapsed)):
            check(sum(values) == row[op + "_SUM"][field+"_ns"], "time sum")
            values.sort()
            if field == "elapsed":
                for tag, rank in (("p50", 5000), ("p99", 9900), ("p999", 9990), ("p9999", 9999)):
                    check(percentile(values, rank) == stats[tag+"_ns"], "latency percentile")
            else:
                check(percentile(values, 9900) == stats[field+"_p99_ns"], "client percentile")
    return groups


def windows(row):
    items = row["windows"]
    p, load, cap = row["plan"], row["LOAD"], row["CAPACITY"]
    check(len(items) == p["seconds"] and p.get("windows") == 1, "wrong window count")
    prior = 0
    for i, win in enumerate(items, 1):
        check(win["second"] == i and min(v for k, v in win.items() if k != "clock") >= 0 and
              win["gets"] + win["sets"] + win["refused"] == p["rate"] and
              win["backlog"] <= prior + p["rate"] and win["late"] <= win["gets"],
              "window arrivals")
        check(0 < win["p99_ns"] <= win["p999_ns"] <= win["max_ns"] and
              max(win["dispatch_p99_ns"], win["rtt_p99_ns"]) <= win["p99_ns"] and
              win["set_p99_ns"] <= row["SET"]["max_ns"] and
              bool(win["set_p99_ns"]) == bool(win["sets"]) and
              bool(win["late"]) == (win["max_ns"] >= TARGET) and
              (win["p99_ns"] >= TARGET or win["late"] <= win["gets"] // 100), "window latency")
        prior = win["backlog"]
    check(prior == cap["offered"] - cap["refused_in_window"] - load["in_window"] and
          max(w["max_ns"] for w in items) == row["GET"]["max_ns"], "end backlog or max")
    for field in ("gets", "sets", "refused"):
        name = {"gets": "GET", "sets": "SET", "refused": "REFUSED"}[field]
        check(sum(w[field] for w in items) == row[name]["samples"], "window operation count")
    if "hot_keys" in p:
        check(sum(w["late"] for w in items) == sum(row["GET_LATE"][k] for k in
              ("combined", "both", "dispatch_only", "rtt_only")), "hot late GET count")


def validate(row):
    wide_validate(row)
    validate_clocks(row)
    p = row["plan"]
    check(("windows" in row) == bool(p.get("windows")), "missing or unexpected windows")
    if "windows" in row:
        windows(row)
    check(("timing" in row) == bool(p.get("trace_dispatch")), "missing or unexpected timing")
    if "timing" not in row:
        return
    all_gets, late = row["timing"]["all"], row["timing"]["late"]
    for group in (all_gets, late):
        blocked = group["after_get"] + group["after_set"]
        check(set(group) == {"samples", "armed", "after_get", "after_set", *PHASES}
              and min(group.values()) >= 0 and group["armed"] + blocked <= group["samples"]
              and bool(blocked) == bool(group["blocked"]) and (group["armed"] or not group["timer"]),
              "invalid phase totals")
        if p.get("poll_workers"):
            check(group["armed"] == group["timer"] == group["send"] == 0, "sleep in poll mode")
    d = row["DISPATCH"]
    check(all_gets["samples"] == row["GET"]["samples"] and
          all_gets["after_get"] == d["after_get"] and all_gets["after_set"] == d["after_set"] and
          all_gets["blocked"] == d["blocked_ns"] and
          sum(all_gets[k] for k in PHASES[1:-1]) == d["other_ns"] and
          all_gets["rtt"] == row["GET_SUM"]["rtt_ns"], "dispatch mismatch")
    slow_ns = sum(late[k] for k in PHASES)
    check(all(late[k] <= all_gets[k] for k in all_gets) and
          late["samples"] * TARGET <= slow_ns <= late["samples"] * row["GET"]["max_ns"] and
          row["GET_SUM"]["elapsed_ns"] - slow_ns <= (all_gets["samples"]-late["samples"])*(TARGET-1),
          "late arrivals")
    if p.get("hot_keys"):
        summary = row["GET_LATE"]
        check(sum(summary[k] for k in ("combined", "both", "dispatch_only", "rtt_only")) ==
              late["samples"] and summary["rtt_ns"] == late["rtt"] and
              summary["dispatch_ns"] + late["rtt"] == slow_ns, "late GET counters")


def report(suite, rows):
    for row in rows:
        validate(row)
    wide_report(suite, rows)
    if suite in WINDOW_SUITES:
        print()
        print("| Case | Passing seconds | Late GETs | Lowest P99 µs | Worst P99 µs | "
              "Worst second | Peak backlog | End backlog | Drain µs |")
        print("|---|" + "---:|" * 8)
        for row in rows:
            items = row["windows"]
            passed = sum(w["p99_ns"] < TARGET and not w["refused"] for w in items)
            lo = min(w["p99_ns"] for w in items)
            worst = max(items, key=lambda w: w["p99_ns"])
            print(f"| {row['case'].split('-4-')[1]} | {passed}/{len(items)} | "
                  f"{sum(w['late'] for w in items):,} | {lo/1e3:,.1f} | {worst['p99_ns']/1e3:,.1f} | "
                  f"{worst['second']} | {max(w['backlog'] for w in items):,} | "
                  f"{items[-1]['backlog']:,} | {row['LOAD']['drain_ns']/1e3:,.1f} |")
    if suite == "watch":
        report_clocks(rows)
    if suite != "dispatch":
        return
    print()
    print("| Case | Late GETs | Blocked | After SET | Timer eligible | Previous reply | Preparation | "
          "Sleep | Revisit | Spin to send | RTT |")
    print("|---|" + "---:|" * 10)
    for row in rows:
        g = row["timing"]["late"]
        total = sum(g[k] for k in PHASES)
        shares = " | ".join(f"{100*g[k]/total:.1f}%" if total else "—" for k in PHASES)
        print(f"| {row['case'].split('-4-')[1]} | {g['samples']:,} | {g['after_get']+g['after_set']:,} | "
              f"{g['after_set']:,} | {g['armed']:,} | {shares} |")


def load(path):
    row = read(path)
    if path.name.startswith("watch-"):
        with (path / "clocks").open() as f:
            match(f, row)
    if path.name.startswith("dispatch-"):
        with (path / "client").open() as f:
            row["timing"] = inspect(f, row)
    return row


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("suite", choices=CLIENT_SUITES)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([load(args.input / name) for name in order(args.suite)] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(args.suite, rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
