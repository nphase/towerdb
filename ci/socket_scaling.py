# SPDX-License-Identifier: BUSL-1.1
"""Compare client connection counts at the same scheduled arrivals and target placement."""
import argparse
import json
from pathlib import Path

from cycle_ledger import requests
from durable_report import check


def counters(row):
    p, values = row["plan"], row["STREAM"]
    clients = p["clients"]
    expected = {"peak_per_lane": values["peak_per_lane"]}
    if clients != 20:
        for i in range(clients):
            expected[f"gets{i}"] = expected[f"sets{i}"] = 0
        for key, write in requests(p["keys"], p["rate"] * p["seconds"]):
            expected[("sets" if write else "gets") + str(key % clients)] += 1
    check(values == expected, "different request distribution across sockets")
    wait, total = row["DISPATCH"], row["GET_SUM"]
    check(min(wait.values()) >= 0 and wait["after_get"] + wait["after_set"] <= row["GET"]["samples"]
          and all(sum(w[key] for w in row["windows"]) == wait[key] for key in ("blocked_ns", "other_ns"))
          and wait["blocked_ns"] + wait["other_ns"] == total["dispatch_ns"]
          and row["GET_LATE"]["blocked_ns"] <= wait["blocked_ns"]
          and total["dispatch_ns"] + total["rtt_ns"] == total["elapsed_ns"], "client timing totals")


def validate(row):
    from target_scaling import validate as validate_target
    clients = row["plan"]["clients"]
    check(row["target_cores"] == 4 and clients in (20, 40, 60), "unexpected configuration")
    counts = validate_target(row, plain=True, clients=clients)
    counters(row)
    return counts


def report(rows, pilot=False):
    sizes = [(16_000, n) for n in (20, 40, 60)]
    if not pilot:
        sizes += [(1_000_000, n) for n in (20, 40, 60, 60, 40, 20)]
    check([(r["plan"]["keys"], r["plan"]["clients"]) for r in rows] == sizes and
          len({r["case"] for r in rows}) == len(sizes), "missing or reordered trial")
    names = ["s20", "s40", "s60", "m20a", "m40a", "m60a", "m60b", "m40b", "m20b"]
    check([r["case"] for r in rows] == ["cycle-match-links-"+s for s in names[:len(sizes)]],
          "trial identity")
    for group in (rows[:3], rows[3:]):
        for row in group:
            baseline = group[0]
            check(row["seed"] == baseline["seed"] and row["digest"] == baseline["digest"] and
                  all(row["opening"][field] == baseline["opening"][field]
                      for field in ("num_read_ops", "bytes_read", "tick_rate")),
                  "unmatched populations or startup")
    stats = [validate(r) for r in rows]
    print("| Keys | Sockets | GET p50 ms | GET p99 ms | Dispatch p99 ms | Reply p99 ms | "
          "SET p99 ms | Late GETs | Peak backlog | Drain ms | Refused |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        p, g, w = r["plan"], r["GET"], r["windows"]
        print(f'| {p["keys"]:,} | {p["clients"]} | {g["p50_ns"]/1e6:.3f} | {g["p99_ns"]/1e6:.3f} | '
              f'{g["dispatch_p99_ns"]/1e6:.3f} | {g["rtt_p99_ns"]/1e6:.3f} | '
              f'{r["SET"]["p99_ns"]/1e6:.3f} | {sum(t["late"] for t in w):,} | '
              f'{max(t["backlog"] for t in w):,} | {r["LOAD"]["drain_ns"]/1e6:.3f} | '
              f'{r["CAPACITY"]["refused"]:,} |')
    print()
    print("| Keys | Sockets | GETs waiting for GET | GETs waiting for SET | Mean wait µs | "
          "Other dispatch µs | Mean reply µs | Flushes | Target mean write µs |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, (_, _, flushes, _, write_us) in zip(rows, stats):
        p, d, divisor = r["plan"], r["DISPATCH"], 1000*r["GET"]["samples"]
        print(f'| {p["keys"]:,} | {p["clients"]} | {d["after_get"]:,} | {d["after_set"]:,} | '
              f'{d["blocked_ns"]/divisor:,.2f} | {d["other_ns"]/divisor:,.2f} | '
              f'{r["GET_SUM"]["rtt_ns"]/divisor:,.2f} | {flushes:,} | {write_us:,.1f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    report([json.loads(line) for line in args.data.read_text().splitlines()], args.pilot)
