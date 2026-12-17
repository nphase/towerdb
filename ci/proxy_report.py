# SPDX-License-Identifier: BUSL-1.1
"""Validate the authenticated loopback SPDK comparison, preserving all passes."""
import argparse
import json
from pathlib import Path
from durable_report import check
from stall_report import read_trial
from yield_report import measure

ORDER = [f"{kind}-{dist}-{route}" for dist in ("uniform", "hot") for kind, routes in
         (("plain", "direct-1 proxy-1 tls-1 tls-2 proxy-2 direct-2"), ("trace", "direct-1 proxy-1 tls-1"))
         for route in routes.split()]


def capture(root):
    for name in ORDER:
        kind, dist, route, _ = name.split("-")
        path = root / name
        row = dict(case=name, **measure(path, kind, dist))
        info = dict(line.split(":", 1) for line in (path / "info").read_text().splitlines() if ":" in line)
        row["proxy_millicpu"] = int(info["proxy_millicpu"])
        if route != "direct":
            row["backend"] = {k: int(info[k]) for k in ("qmax", "smax", "stot", "econ", "eresp")}
        if kind == "trace":
            row["trace"] = read_trial(path)
        yield row


def report(rows):
    check(len(rows) == len(ORDER), "incomplete comparison")
    print("| Workload | Route | GET P99 | P99.9 | SET P99 | In window | Server CPU | Proxy CPU | Max queued |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for row, name in zip(rows, ORDER):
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


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path, help="directory with trial logs or a saved JSONL file")
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = (list(capture(args.input)) if args.input.is_dir() else
            [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows))
