# SPDX-License-Identifier: BUSL-1.1
"""Compare durable DB reads with a full cache and a separate response probe."""
import argparse
from pathlib import Path

from admission_report import exact_deadlines
from cycle_report import wire_order
from durable_report import check
from maintenance_report import verify
from pcie_queue import read
from wire_hosts import same_pair
from rotation_report import pairs


def cache_counts(row):
    m = row["info"]
    hits, misses = m["trial_cache_page_hits"], m["trial_cache_page_misses"]
    cached, disk, skipped = (sum(o[k] for o in m["owners"]) for k in
                             ("cached_gets", "async_gets", "unplanned_gets"))
    check(cached+disk+skipped == row["GET"]["samples"] and hits >= cached and
          m["trial_pages_read"] >= disk and misses >= disk, "cache totals")
    return cached, disk, skipped, hits, misses


def partial_report(rows):
    check([r["case"] for r in rows] == wire_order("pcie-partial") and
          len({r["digest"] for r in rows}) == len({r["info"]["scratch_device_pages"] for r in rows}) == 1,
          "incomplete or changed partial workload")
    same_pair(rows, required=True)
    print("| Trial | MiB | Cache GETs | SSD GETs | No plan | Page hits | Page misses | "
          "GET p99 µs | 8 KiB p99 µs | SET p99 µs | SIZ p99 µs | Late GETs | Missed seconds |")
    print("|---:|" + "---:|"*12)
    for r in rows:
        verify(dict(row=r))
        counts = cache_counts(r)
        d = exact_deadlines(r)
        cells = [f'{r[op]["p99_ns"]/1000:,.1f}' for op in ("GET", "GET_8192", "SET", "SIZ")]
        print(f'| {r["cache_trial"]} | {r["info"]["cache_mib"]} | ' +
              ' | '.join(f'{n:,}' for n in counts) + ' | ' + ' | '.join(cells) +
              f' | {d["late"]:,} | {d["missed_seconds"]} |')


def report(items):
    comparisons = pairs(items, cache=True)
    print("| Trial | MiB | Trace | Pages read | GET p99 µs | RTT p99 µs | 8 KiB p99 µs | SET p99 µs | "
          "Worst second µs | Late GETs | Missed seconds |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for item in items:
        r = item["row"]
        m, g, d = r["info"], r["GET"], exact_deadlines(r)
        trace = "yes" if "commands" in item else "no"
        print(f'| {r["cache_trial"]} | {m["cache_mib"]} | {trace} | {m["trial_pages_read"]:,} | '
              f'{g["p99_ns"]/1000:,.1f} | {g["rtt_p99_ns"]/1000:,.1f} | {r["GET_8192"]["p99_ns"]/1000:,.1f} | '
              f'{r["SET"]["p99_ns"]/1000:,.1f} | {max(w["p99_ns"] for w in r["windows"])/1000:,.1f} | '
              f'{d["late"]:,} | {d["missed_seconds"]} |')
    print()
    print("| Uncached | Resident | GET p99 change | RTT p99 change | SET p99 change | "
          "GET wait behind earlier replies, s |")
    print("|---:|---:|---:|---:|---:|---:|")
    for control, cached in comparisons:
        a, b = control["row"], cached["row"]
        change = [b[op][key]/a[op][key]-1 for op, key in
                  (("GET", "p99_ns"), ("GET", "rtt_p99_ns"), ("SET", "p99_ns"))]
        print(f'| {a["cache_trial"]} | {b["cache_trial"]} | ' +
              ' | '.join(f'{v:+.1%}' for v in change) +
              f' | {a["DISPATCH"]["blocked_ns"]/1e9:.2f} → {b["DISPATCH"]["blocked_ns"]/1e9:.2f} |')
    print()
    print("| Trial | SIZ p99 µs | RTT p99 µs | 1 KiB p99 µs | 4 KiB p99 µs | 8 KiB p99 µs | Late SIZ |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for item in items:
        r = item["row"]
        probe = r["SIZ"]
        fields = ("p99_ns", "rtt_p99_ns", "1024_p99_ns", "4096_p99_ns", "8192_p99_ns")
        print(f'| {r["cache_trial"]} | ' + ' | '.join(f'{probe[k]/1000:.1f}' for k in fields) +
              f' | {probe["late"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    cli.add_argument("--partial", action="store_true")
    args = cli.parse_args()
    (partial_report if args.partial else report)(read(args.results))
