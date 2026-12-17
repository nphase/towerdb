# SPDX-License-Identifier: BUSL-1.1
"""Validate complete remote trial sets and report latency and backlog."""
import argparse
import json
from pathlib import Path
from durable_report import check


def check_proxy(row, poll_proxy):
    # Old reports predate the runtime query and used the waiting proxy.
    if "proxy_settings" in row or poll_proxy:
        check(row.get("proxy_settings") == {"Nbthread": 1, "BusyPolling": int(poll_proxy)},
              "wrong proxy profile")


def collect(server, client):
    logs = (server, client)
    for role, log in zip(("server", "client"), logs):
        check([s for s in log.splitlines() if s.startswith("PEER_COMPLETE ")] ==
              [f"PEER_COMPLETE {role}"], "incomplete host")
    starts = [[line for line in log.splitlines() if line.startswith("PEER_START ")] for log in logs]
    check(starts[0] == starts[1], "different plans")
    rows = [json.loads(line.split(" ", 1)[1]) for line in server.splitlines() if line.startswith("PEER_RESULT ")]
    check(len(starts[0]) == len(rows), "missing trial")
    for start, r in zip(starts[0], rows):
        suffix = ""
        if "proxy_settings" in r:
            live = r["proxy_settings"]
            check(isinstance(live, dict) and live.get("BusyPolling") in (0, 1),
                  "invalid live proxy settings")
            check_proxy(r, bool(live["BusyPolling"]))
            suffix = f" proxy={live['BusyPolling']}"
        check(start == f"PEER_START {r['index']} {r['plan']['rate']} {'hot_keys' in r['plan']} {r['trace']}{suffix}",
              "start mismatch")
    return rows


def report(rows, smoke=False, workers=0, poll_proxy=False):
    rates = [1000, 1000] if smoke else [4500, 4500, 1000, 1000, 3000, 3000, 4500, 4500, 4500, 4500, 4500, 4500]
    check(len(rows) == len(rates), "incomplete comparison")
    print("| Mix | Ops/s | Trace | GET P99 | P99.9 | RTT P99 | SET P99 | In window | Max block | DB / proxy CPU |")
    print("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for i, (rate, r) in enumerate(zip(rates, rows)):
        check_proxy(r, poll_proxy)
        hot = i in (1, 3, 5, 7, 9, 10)
        tracing = i == 0 if smoke else 2 <= i <= 9
        expected = dict(rate=rate, keys=4096, value_bytes=8192, clients=16, seconds=8)
        if workers:
            expected["poll_workers"] = workers
        if hot:
            expected.update(hot_keys=128, hot_percent=90)
        check(r["index"] == i and r["trace"] is tracing and r["plan"] == expected, "schedule")
        load, get, put = r["load"], r["get"], r["set"]
        n = rate * 8
        check(load["completed"] == n == get["samples"] + put["samples"] and
              0 <= load["in_window"] <= n and load["drain_ns"] >= 0 and
              (load["in_window"] == n) == (load["drain_ns"] == 0), "workload totals")
        check(r["commits"] == put["samples"] + 4096 and not r["checkpoints"], "commit totals")
        proxy = r["backend"]
        check(proxy["stot"] >= 17 and proxy["smax"] >= 16 and proxy["qmax"] >= 0 and
              proxy["econ"] == proxy["eresp"] == 0, "proxy")
        check(min(r["server_millicpu"], r["proxy_millicpu"]) > 0 and
              min(r["retransmits"], r["client_retransmits"]) >= 0, "host counters")
        for op in (get, put):
            check(0 < op["samples"] < n and 0 < op["p50_ns"] <= op["p99_ns"] <= op["p999_ns"] <=
                  op["p9999_ns"] <= op["max_ns"], "client percentiles")
        block = "—"
        if tracing:
            check(0 <= r["server_ge250"] <= get["samples"] and
                  max(r["rtt_ge250"], r["dispatch_ge250"]) <= r["late_gets"] <= get["samples"],
                  "traced request counts")
            check(bool(r["onset"]) == bool(r["max_block_ns"]) == bool(r["blocked"]), "backlog")
            check(0 < r["async_gets"] <= get["samples"] and r["queue_peak"] <= 16, "async work")
            for key in ("first", "first_set", "longest", "onset"):
                e = r[key]
                if e is None:
                    check(key != "longest", "missing longest RTT")
                    continue
                times = [e[k] for k in ("queue", "prepare", "data", "first_flush", "descriptor",
                                         "final_flush", "decode", "send")]
                check(sum(times) == e["server"] and min(times) >= 0 and e["op"] in ("GET", "SET") and
                      1 <= e["lane"] <= 16 and 0 <= e["scheduled"] < 8 * 10**9, "stage timing")
            block = f"{r['max_block_ns']/1000:,.1f}"
        else:
            for op in ("get", "set"):
                sums = r[op + "_sum"]
                check(sums["rtt_ns"] + sums["dispatch_ns"] == sums["elapsed_ns"], "untraced times")
        times = [get["p99_ns"], get["p999_ns"], get["rtt_p99_ns"], put["p99_ns"]]
        cells = ["hot" if hot else "uniform", f"{rate:,}", "yes" if tracing else "no",
                 *(f"{v/1000:,.1f}" for v in times), f"{load['in_window']:,}", block,
                 f"{r['server_millicpu']/1000:.3f} / {r['proxy_millicpu']/1000:.3f}"]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("server", type=Path, help="server output or saved JSONL")
    cli.add_argument("client", type=Path, nargs="?")
    cli.add_argument("--save", type=Path)
    cli.add_argument("--ram-test", action="store_true")
    cli.add_argument("--poll-workers", type=int, choices=range(1, 17), default=0)
    cli.add_argument("--poll-proxy", action="store_true")
    args = cli.parse_args()
    text = args.server.read_text()
    rows = (collect(text, args.client.read_text()) if args.client else
            [json.loads(line) for line in text.splitlines()])
    report(rows, args.ram_test, args.poll_workers, args.poll_proxy)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows))
