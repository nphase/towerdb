# SPDX-License-Identifier: BUSL-1.1
"""Compare page and sector GETs with identical per-owner schedules and restart checks."""
import argparse
import json
from pathlib import Path

from cycle_report import sector_order, validate as validate_cycle
from durable_report import check
from fill_report import read
from pcie_tail import window_exceptions
from pcie_wait import bin_floor
from shared_get_report import load, validate

SUITES = ("512-four-0-0", "512-four-0-120", "512-four-128-120", "512-idle-0-120",
          "512-seastar-0-120", "4096-four-0-120")


def order():
    for i, setting in enumerate(SUITES):
        for arm in (("S1", "N1", "N2", "S2") if i%2 else ("N1", "S1", "S2", "N2")):
            yield f"sectors{setting}-{arm}"


def burst(row):
    """Bound the worst floor(1%) if every sample that slow belongs to one second."""
    g = row["GET"]
    floor = bin_floor(g["p99_ns"])
    tail = g["samples"] // 100
    selected = [w for w in row["windows"] if w["max_ns"] >= floor]
    if len(selected) != 1:
        return None
    w, = selected
    check(w["gets"] >= tail, "insufficient burst samples")
    # These four-second tests have only an aggregate dispatch budget.
    # Allow all time outside preceding replies to occur in this second.
    exceptions = window_exceptions(w, floor, tail, row["DISPATCH"]["other_ns"])
    return w["second"], floor, tail, tail - exceptions


def cycle_rows(path, collect=False):
    if collect:
        rows = [json.loads((path/name/"verified").read_text()) for name in sector_order()]
    else:
        rows = list(map(json.loads, path.read_text().splitlines()))
    check([r["case"] for r in rows] == sector_order(), "missing or reordered churn trials")
    for row in rows:
        validate_cycle(row)
    return rows


def cycle_table(rows):
    yield "| Run | Refused | Cleanups | Shorter reads | MiB saved | GET p50 µs | GET p99 µs | RTT p99 µs | Late GETs |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        _, policy, _, _, rep = r["case"].split("-")
        g, m = r["GET"], r["info"]
        trimmed = sum(o.get("trimmed_gets", 0) for o in m["owners"])
        saved = sum(o.get("get_bytes_saved", 0) for o in m["owners"])
        yield (f"| {policy} {rep} | {r['CAPACITY']['refused']:,} | {m['checkpoints']:,} | {trimmed:,} | "
               f"{saved/2**20:,.2f} | {g['p50_ns']/1000:,.1f} | {g['p99_ns']/1000:,.1f} | "
               f"{g['rtt_p99_ns']/1000:,.1f} | {sum(w['late'] for w in r['windows']):,} |")


def table(rows):
    yield "| Runtime | LBA B | Hot keys | Delay µs | Run | Read MiB | GET p50 µs | GET p99 µs | RTT p99 µs | Late GETs |"
    yield "|---|---:|---:|---:|---|---:|---:|---:|---:|---:|"
    for r in rows:
        unit, runtime, hot, delay, arm = r["case"].split("-")
        g = r["GET"]
        yield (f"| {runtime} | {unit[7:]} | {hot} | {delay} | {arm} | {r['device']['bytes_read']/2**20:.2f} | "
               f"{g['p50_ns']/1000:,.1f} | {g['p99_ns']/1000:,.1f} | {g['rtt_p99_ns']/1000:,.1f} | "
               f"{sum(w['late'] for w in r['windows']):,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--collect-cycle", type=Path)
    source.add_argument("--cycle", type=Path)
    source.add_argument("--results", type=Path)
    source.add_argument("--order", action="store_true")
    args = cli.parse_args()
    if args.collect:
        for name in order():
            row = read(args.collect/name)
            validate(row)
            print(json.dumps(row, separators=(",", ":"), sort_keys=True))
    elif args.collect_cycle:
        for row in cycle_rows(args.collect_cycle, collect=True):
            print(json.dumps(row, separators=(",", ":"), sort_keys=True))
    elif args.cycle:
        print("\n".join(cycle_table(cycle_rows(args.cycle))))
    elif args.order:
        print(*(name.removeprefix("sectors") for name in order()))
    else:
        rows = load(args.results, order)
        print("\n".join(table(rows)))
        for row in rows:
            if row["GET"]["p99_ns"] >= 47_000_000:
                print(row["case"], "burst (second, floor ns, slowest count, minimum queued)", burst(row))
