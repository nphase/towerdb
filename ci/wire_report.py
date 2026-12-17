# SPDX-License-Identifier: BUSL-1.1
"""Check route, connection, ledger, latency and foreground publication totals."""
import argparse
import json
from pathlib import Path

from cycle_report import validate, wire_order
from durable_report import check


def verify(row):
    validate(row)
    check(row["case"] in wire_order() + wire_order(True), "unexpected path")
    route = row["case"].split("-")[3]
    check(row["route"] == route and row["tls"] is (route in ("tls", "peer")), "wrong transport")
    check(min(row[k] for k in ("client_retransmits", "server_retransmits", "proxy_ticks")) >= 0
          and row["server_elapsed_ns"] >= row["plan"]["seconds"] * 10**9, "process counters")
    if route == "direct":
        check("backend" not in row and not row["proxy_ticks"], "proxy on direct route")
    else:
        px = row["backend"]
        check(px["stot"] == 21 and 20 <= px["smax"] <= 21 and px["qmax"] >= 0 and
              px["econ"] == px["eresp"] == 0 and row["proxy_ticks"] > 0, "proxy totals")
    check(all(not any(k.startswith("peak_") for k in w) for w in row["windows"]), "local timing")
    late = row["GET_LATE"]
    total, d = row["GET_SUM"], row["DISPATCH"]
    budget = 250000
    n = sum(w["late"] for w in row["windows"])
    fast = row["GET"]["samples"] - n
    check(n == sum(late[k] for k in ("dispatch_only", "rtt_only", "both", "combined")) and
          min(late.values()) >= 0 and late["blocked"] <= min(n, d["after_set"] + d["after_get"]) and
          bool(late["blocked"]) == bool(late["blocked_ns"]) and
          late["blocked_ns"] <= min(late["dispatch_ns"], d["blocked_ns"]) and
          late["dispatch_ns"] - late["blocked_ns"] <= d["other_ns"], "late counts")
    for k in ("dispatch", "rtt"):
        t = k + "_ns"
        check((late[k+"_only"] + late["both"]) * budget <= late[t] <= total[t], "late intervals")
    elapsed = late["dispatch_ns"] + late["rtt_ns"]
    check(n * budget <= elapsed <= n * row["GET"]["max_ns"] and
          0 <= total["elapsed_ns"] - elapsed <= fast * (budget - 1), "late latency sum")


def report(rows, minute=False):
    check([r["case"] for r in rows] == wire_order(minute), "missing or reordered trial")
    if minute:
        print("| Path | GET p99 µs | GET p99.9 µs | SET p99 µs | Seconds over budget | Peak backlog | In window | Refused |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|")
    else:
        print("| Rate | Path | GET p99 µs | GET p99.9 µs | SET p99 µs | Late GETs | Blocked | RTT only | Refused |")
        print("|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        verify(r)
        g, s, late = r["GET"], r["SET"], r["GET_LATE"]
        if minute:
            late_seconds = sum(w["p99_ns"] >= 250000 for w in r["windows"])
            peak = max(w["backlog"] for w in r["windows"])
            print(f'| {r["route"]} {r["case"][-1]} | {g["p99_ns"]/1000:,.1f} | '
                  f'{g["p999_ns"]/1000:,.1f} | {s["p99_ns"]/1000:,.1f} | {late_seconds} | '
                  f'{peak:,} | {r["LOAD"]["in_window"]:,} | {r["CAPACITY"]["refused"]:,} |')
            continue
        n = sum(w["late"] for w in r["windows"])
        print(f'| {r["plan"]["rate"]:,} | {r["route"]} {r["case"][-1]} | {g["p99_ns"]/1000:,.1f} | '
              f'{g["p999_ns"]/1000:,.1f} | {s["p99_ns"]/1000:,.1f} | {n:,} | '
              f'{late["blocked"]:,} | {late["rtt_only"]:,} | {r["CAPACITY"]["refused"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group()
    source.add_argument("--collect", type=Path, help="directory containing the individual trial outputs")
    source.add_argument("--results", type=Path)
    cli.add_argument("--minute", action="store_true")
    args = cli.parse_args()
    if args.collect:
        for case in wire_order(args.minute):
            row = json.loads((args.collect / case / "verified").read_text())
            check(row["case"] == case, "different route")
            verify(row)
            print(json.dumps(row, separators=(",", ":")))
    else:
        suite = "minute" if args.minute else "wire"
        source = args.results or Path(__file__).resolve().parents[1] / "docs/results" / f"docker-cycle-{suite}.jsonl"
        report(list(map(json.loads, source.read_text().splitlines())), args.minute)
