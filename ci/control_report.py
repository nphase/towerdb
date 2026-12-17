# SPDX-License-Identifier: BUSL-1.1
"""Check that the authenticated response-size controls did no timed storage work."""
import argparse
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from durable_report import check
from peer_report import check_proxy, collect


def report(rows, compare=False, poll_proxy=False):
    order = ("ping", "8", "8192", "8192", "8", "ping")
    pairs = [(p, w) for i, p in enumerate(order) for w in ((0, 2) if i < 3 else (2, 0))]
    expected = pairs if compare else [(p, 0) for p in order]
    check(len(rows) == len(expected), "missing control")
    print("| Response | P50 | P99 | P99.9 | Dispatch P99 | RTT P99 | In window | Page hits | DB / proxy CPU |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i, (row, (probe, workers)) in enumerate(zip(rows, expected)):
        check_proxy(row, poll_proxy)
        ping = probe == "ping"
        keys = 0 if ping else 128
        pages = 0 if ping else 3 if probe == "8192" else 1
        label = "ping" if ping else "get"
        plan = dict(keys=keys, value_bytes=0 if ping else int(probe), clients=16, rate=4500, seconds=8)
        plan[label + "_only"] = 1
        if workers:
            plan["poll_workers"] = workers
        check(row["plan"] == plan and row["index"] == i and row["probe"] == probe and
              not row["trace"] and "set" not in row, "unexpected schedule")
        check(row["keys"] == keys and row["pages_read"] == row["cache_page_misses"] ==
              row["checkpoints"] == row["commits"] == 0 and row["cache_mib"] == 4, "storage work")
        check(row["commit_generations"] == keys and row["pages_written"] == keys * (pages + 1) and
              row["cache_page_hits"] == 36000 * pages, "unexpected writes or incomplete cache coverage")
        px = row["backend"]
        check(px["stot"] >= 17 and px["smax"] >= 16 and px["eresp"] == px["econ"] == 0 and
              px["qmax"] >= 0 and min(row["server_millicpu"], row["proxy_millicpu"]) > 0, "proxy")
        load, data, sums, delay = row["load"], row[label], row[label + "_sum"], row["dispatch"]
        check(load["completed"] == data["samples"] == 36000 and 0 <= load["in_window"] <= 36000
              and load["drain_ns"] >= 0 and (load["in_window"] == 36000) == (load["drain_ns"] == 0),
              "response count")
        check(0 < data["p50_ns"] <= data["p99_ns"] <= data["p999_ns"] <= data["p9999_ns"]
              <= data["max_ns"] and sums["elapsed_ns"] == sums["dispatch_ns"] + sums["rtt_ns"] and
              delay["blocked_ns"] + delay["other_ns"] == sums["dispatch_ns"] and delay["after_set"] == 0,
              "timings")
        cells = ["PING" if ping else f"GET {probe} B"]
        if compare:
            cells[0] += " poll" if workers else " threads"
        cells.extend(f"{data[k]/1000:,.1f}" for k in ("p50_ns", "p99_ns", "p999_ns", "dispatch_p99_ns",
                                                    "rtt_p99_ns"))
        cells.extend([f"{load['in_window']:,}", f"{row['cache_page_hits']:,}",
                      f"{row['server_millicpu']/1000:.3f} / {row['proxy_millicpu']/1000:.3f}"])
        print("| " + " | ".join(cells) + " |")


def compare_proxy(wait, poll):
    with redirect_stdout(StringIO()):
        report(wait, True, False)
        report(poll, True, True)
    check(all("proxy_settings" in row for row in wait), "unverified waiting profile")
    print("| Command | Client | Wait p99 µs | Poll p99 µs | Wait p99.9 ms | Poll p99.9 ms |")
    print("|---|---|---:|---:|---:|---:|")
    for probe in ("ping", "8", "8192"):
        for workers in (0, 2):
            def values(rows, key, scale):
                result = [r["ping" if probe == "ping" else "get"][key] / scale for r in rows
                          if r["probe"] == probe and r["plan"].get("poll_workers", 0) == workers]
                return " / ".join(f"{n:,.1f}" if scale == 1000 else f"{n:,.2f}" for n in result)
            command = "PING" if probe == "ping" else f"GET {probe} B"
            driver = "threads" if not workers else "poll"
            cells = [values(rows, k, scale) for k, scale in (("p99_ns", 1000), ("p999_ns", 1e6))
                     for rows in (wait, poll)]
            print("| " + " | ".join([command, driver, *cells]) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("server", type=Path, help="server log or validated JSONL")
    cli.add_argument("client", type=Path, nargs="?")
    cli.add_argument("--save", type=Path)
    cli.add_argument("--compare-clients", action="store_true")
    cli.add_argument("--poll-proxy", action="store_true")
    cli.add_argument("--against-poll", type=Path,
                     help="compare two validated JSONL series, waiting first and polling second")
    args = cli.parse_args()
    log = args.server.read_text()
    rows = (collect(log, args.client.read_text()) if args.client else
            [json.loads(s) for s in log.splitlines()])
    if args.against_poll:
        if args.save or args.poll_proxy or args.client or args.compare_clients:
            cli.error("--against-poll takes two saved control series and no other options")
        compare_proxy(rows, list(map(json.loads, args.against_poll.read_text().splitlines())))
    else:
        report(rows, args.compare_clients, args.poll_proxy)
    if args.save:
        args.save.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows))
