# SPDX-License-Identifier: BUSL-1.1
"""Measure the use and limits of reading past a blocked queue head."""
import argparse
import json
from pathlib import Path

from clock_bounds import expiry_windows
from cycle_report import independent_order, validate
from durable_report import check
from group_probe_report import deadlines, verify_runs


def collect(root, name):
    folder = root/name
    row = json.loads((folder/"verified.json").read_text())
    check(row["case"] == name, "wrong folder")
    row["expiry_windows"] = expiry_windows(json.loads((folder/"clocks").read_text()))
    return row


def window(row):
    trace, data = row["clocks"], row["expiry_windows"]
    count, samples = data["pairs"], data["shortest"]
    check(0 <= count <= trace["samples"]*(trace["samples"]-1)//2 and
          len(samples) == (2 if count else 0), "invalid clock pair count")
    if not count:
        return None
    (i, start, prior, a), (j, b, wall, end) = samples
    ms = 1_000_000
    span = end-start
    check(0 <= i < j < trace["samples"] and
          0 <= start <= a <= b <= end <= trace["duration_ns"] and
          max(a-start, end-b) <= trace["widest_ns"] and
          span < 99*ms and wall//ms-prior//ms >= 100 and
          0 < wall-prior-span <= trace["forward_ns"], "invalid TTL window")
    return span, wall-prior, wall//ms-prior//ms


def inspect(r):
    validate(r)
    window(r)
    m = r["info"]
    issued = checks = resumed = 0
    for o in m["owners"]:
        for k in ("ring_independent_gets", "ring_independent_checks"):
            check((k in o) == bool(m["independent_gets"]), "unexpected lookahead counters")
        queued, arrivals = o["ring_queued_commit_gets"], o["ring_before_clean_gets"]
        hits, examined = o.get("ring_independent_gets", 0), o.get("ring_independent_checks", 0)
        check(0 <= hits <= queued and 0 <= arrivals and queued+arrivals <= m["read_depth"]*o["async_commits"]
              and hits <= examined <= 15*o["async_commits"], "per-commit budget")
        issued += hits
        checks += examined
        resumed += queued
    check(resumed <= r["GET"]["samples"], "queued request count")
    return deadlines(r), resumed, checks, issued


def report(rows, logs=None):
    verify_runs(rows, independent_order(), logs)
    if logs:
        for r in rows:
            check(collect(logs, r["case"]) == r, "changed clock observations")
    results = [inspect(r) for r in rows]
    print("| Policy | GET p50 µs | GET p99 µs | GET p99.9 ms | Reply p99 µs | SET p99 µs | "
          "Late GETs | Missed seconds | Peak backlog | Refused SETs |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, (d, _, _, _) in zip(rows, results):
        g = r["GET"]
        label = "Independent" if r["info"]["independent_gets"] else "Queued"
        print(f'| {label} | {g["p50_ns"]/1e3:,.1f} | {g["p99_ns"]/1e3:,.1f} | '
              f'{g["p999_ns"]/1e6:,.3f} | {g["rtt_p99_ns"]/1e3:,.1f} | '
              f'{r["SET"]["p99_ns"]/1e3:,.1f} | {d["late"]:,} | {d["missed_seconds"]} | '
              f'{max(w["backlog"] for w in r["windows"]):,} | {r["CAPACITY"]["refused"]:,} |')
    print()
    print("| Policy | Queued reads during commits | Entries checked | Reads past head | "
          "Completed/s | Server CPUs | Client CPUs | Clock forward µs | Clock back µs | Verified |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, (_, resumed, checked, issued) in zip(rows, results):
        label = "Independent" if r["info"]["independent_gets"] else "Queued"
        rate = r["LOAD"]["completed"] / (r["plan"]["seconds"] + r["LOAD"]["drain_ns"]/1e9)
        server = r["ticks"] / r["hz"] / (r["elapsed_ns"]/1e9)
        client = r["client_cpu_ns"] / r["elapsed_ns"]
        clock = r["clocks"]
        print(f'| {label} | {resumed:,} | {checked:,} | {issued:,} | {rate:,.1f} | '
              f'{server:.2f} | {client:.2f} | {clock["forward_ns"]/1000:,.1f} | '
              f'{clock["backward_ns"]/1000:,.1f} | {r["checked"]:,} |')

    print()
    print("| Run | Clock pairs | Shortest steady upper bound ms | Wall elapsed ms | Integer wall change ms |")
    print("|---:|---:|---:|---:|---:|")
    for n, r in enumerate(rows, 1):
        times = window(r)
        if times:
            span, wall, change = times
            print(f'| {n} | {r["expiry_windows"]["pairs"]} | {span/1e6:.6f} | {wall/1e6:.6f} | {change} |')
        else:
            print(f"| {n} | 0 | – | – | – |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path, nargs="?")
    cli.add_argument("--collect", type=Path)
    cli.add_argument("--logs", type=Path)
    args = cli.parse_args()
    if args.collect:
        check(not args.data and not args.logs, "use --collect alone")
        for name in independent_order():
            print(json.dumps(collect(args.collect, name), separators=(",", ":")))
    else:
        check(args.data is not None, "expected results file")
        report([json.loads(s) for s in args.data.read_text().splitlines()], args.logs)
