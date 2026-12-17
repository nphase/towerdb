# SPDX-License-Identifier: BUSL-1.1
"""Validate the authenticated loopback SPDK comparison, preserving all passes."""
import argparse
import json
from pathlib import Path
from durable_report import check
from stall_report import CAUSES, INTERVALS, read_trial
from yield_report import measure

ORDER = [f"{kind}-{dist}-{route}" for dist in ("uniform", "hot") for kind, routes in
         (("plain", "direct-1 proxy-1 tls-1 tls-2 proxy-2 direct-2"), ("trace", "direct-1 proxy-1 tls-1"))
         for route in routes.split()]
LOCAL_ORDER = [f"trace-{dist}-{route}" for dist in ("uniform", "hot")
               for route in ("direct-1", "proxy-1", "tls-1", "tls-2", "proxy-2", "direct-2")]


def capture(root, *, loopback=False):
    for name in (LOCAL_ORDER if loopback else ORDER):
        kind, dist, route, _ = name.split("-")
        path = root / name
        row = dict(case=name, **measure(path, kind, dist))
        info = dict(line.split(":", 1) for line in (path / "info").read_text().splitlines() if ":" in line)
        row["proxy_millicpu"] = int(info["proxy_millicpu"])
        if route != "direct":
            row["backend"] = {k: int(info[k]) for k in ("qmax", "smax", "stot", "econ", "eresp")}
        if kind == "trace":
            row["trace"] = read_trial(path, loopback=loopback)
        yield row


def report(rows, *, loopback=False):
    order = LOCAL_ORDER if loopback else ORDER
    check(len(rows) == len(order), "incomplete comparison")
    print("| Workload | Route | GET P99 | P99.9 | SET P99 | In window | Server CPU | Proxy CPU | Max queued |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for row, name in zip(rows, order):
        kind, dist, route, run = name.split("-")
        check(row["case"] == name and row["async_commits"] == 9457 and row["keys"] == 4096 and
              row["reactor_queue_depth"] == row["rejected_commands"] == row["checkpoints"] ==
              row["yield_reads"] == 0 and row["server_millicpu"] > 0, "server totals")
        for op, count in (("GET", 30639), ("SET", 5361)):
            data, sums = row[op], row[op + "_SUM"]
            check(data["samples"] == count and 0 < data["p50_ns"] <= data["p99_ns"] <= data["p999_ns"]
                  <= data["p9999_ns"] <= data["max_ns"], "client totals")
            check(sums["rtt_ns"] + sums["dispatch_ns"] == sums["elapsed_ns"], "client timings")
        load = row["load"]
        check(load["completed"] == 36000 and 0 <= load["in_window"] <= 36000 and
              (load["in_window"] == 36000) == (load["drain_ns"] == 0), "window")
        if kind == "trace":
            t = row["trace"]
            check(t["get"] == row["GET"] and t["set"] == row["SET"] and t["load"] == load, "traces")
        wait = "—"
        if route == "direct":
            check(row["proxy_millicpu"] == 0 and "backend" not in row, "unexpected proxy")
        else:
            backend = row["backend"]
            check(backend["stot"] >= 17 and backend["smax"] >= 16 and backend["eresp"] ==
                  backend["econ"] == 0 and row["proxy_millicpu"] > 0 and backend["qmax"] >= 0,
                  "proxy totals")
            wait = str(backend["qmax"])
        times = [row["GET"]["p99_ns"], row["GET"]["p999_ns"], row["SET"]["p99_ns"]]
        cells = [dist + (" traced" if kind == "trace" else ""), route + " " + run,
                 *(f"{v/1000:,.1f}" for v in times), f"{load['in_window']:,}",
                 f"{row['server_millicpu']/1000:.3f}", f"{row['proxy_millicpu']/1000:.3f}", wait]
        print("| " + " | ".join(cells) + " |")

    if loopback:
        print()
        print("| Mix | Route | Late GETs | Dispatch | Before admission | In server | After send | Multiple | Combined | Overlap |")
        print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for row in rows:
            _, dist, route, run = row["case"].split("-")
            t = row["trace"]
            parts = t["loopback"]
            counts, totals, tails = (parts[name] for name in ("counts", "sum_ns", "p99_ns"))
            check(set(counts) == set(CAUSES) and set(totals) == set(tails) == set(INTERVALS) and
                  min(*counts.values(), *totals.values(), *tails.values()) >= 0, "loopback fields")
            check(sum(totals.values()) == row["GET_SUM"]["elapsed_ns"] and
                  totals["dispatch"] == row["GET_SUM"]["dispatch_ns"] and
                  all(tails[k] <= min(totals[k], t["get"]["max_ns"]) for k in INTERVALS), "interval timings")
            check(0 <= parts["overlaps"] <= t["get"]["samples"] and
                  sum(counts.values()) == t["late_gets"] <= t["get"]["samples"] and
                  counts["dispatch"] <= t["dispatch_ge250"] <= counts["dispatch"] + counts["multiple"],
                  "late intervals")
            first, event = parts["onset_ns"], t["onset"]
            check((first is None) == (event is None), "missing onset")
            if event:
                check(set(first) == set(INTERVALS) and min(first.values()) >= 0 and
                      first["dispatch"] == event["dispatch"] and first["server"] <= event["server"] and
                      sum(first.values()) == event["dispatch"] + event["rtt"], "onset timings")
            cells = [dist, route + " " + run, f"{t['late_gets']:,}",
                     *(f"{counts[k]:,}" for k in CAUSES), str(parts["overlaps"])]
            print("| " + " | ".join(cells) + " |")
        print()
        print("| Mix | Route | Dispatch P99 | Before admission P99 | In server P99 | After send P99 |")
        print("|---|---|---:|---:|---:|---:|")
        for row in rows:
            _, dist, route, run = row["case"].split("-")
            p99 = row["trace"]["loopback"]["p99_ns"]
            cells = [dist, route + " " + run, *(f"{p99[k]/1000:,.1f}" for k in INTERVALS)]
            print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path, help="directory with trial logs or a saved JSONL file")
    cli.add_argument("--save", type=Path)
    cli.add_argument("--loopback", action="store_true", help="same-clock loopback suite only")
    args = cli.parse_args()
    rows = (list(capture(args.input, loopback=args.loopback)) if args.input.is_dir() else
            [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows, loopback=args.loopback)
    if args.save:
        args.save.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows))
