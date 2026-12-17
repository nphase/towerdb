# SPDX-License-Identifier: BUSL-1.1
"""Validate the matched SPDK frontend or scheduling runs, including recovery."""
import argparse
import json
from pathlib import Path
from durable_report import check


MIXES = ("ping", "cache", "uniform", "hot", "clean", "overload")
ORDER = [(f"runtime-{mix}-{engine}-{run}", mix, engine) for mix in MIXES
         for engine, run in (("native", 1), ("seastar", 1), ("seastar", 2), ("native", 2))]


SCHEDULE = [(f"schedule-{mix}-{policy}-{run}", mix, "native")
            for mix in ("overload", "skewed", "uniform", "hot")
            for run, policies in ((1, ("inline", "yield", "budget")), (2, ("budget", "yield", "inline")))
            for policy in policies]


def report(rows, schedule=False):
    order = SCHEDULE if schedule else ORDER
    check(len(rows) == len(order), "incomplete comparison")
    extra = " GET RTT P99 | Blocked |" if schedule else ""
    print(f"| Mix | Server | Read P99 | P99.9 | SET P99 |{extra} In window | Ops/s | CPU µs/op | Peak MiB | Switches |")
    print("|---|---|" + "---:|" * (10 if schedule else 8))
    for r, (name, mix, engine) in zip(rows, order):
        policy = name.split("-")[2]
        rate, seconds = (32000, 4) if mix in ("overload", "skewed") else (4500, 8)
        n = rate * seconds
        keys = {"ping": 0, "cache": 128}.get(mix, 4096)
        probe = mix in ("ping", "cache")
        label = "PING" if mix == "ping" else "GET"
        plan = dict(keys=keys, value_bytes=8192 if keys else 0, clients=16, rate=rate, seconds=seconds)
        if probe:
            plan[label.lower() + "_only"] = 1
        if mix in ("hot", "skewed"):
            plan.update(hot_keys=128, hot_percent=90)
        check(r["case"] == name and r["engine"] == engine and r["plan"] == plan, "changed workload")
        check(r["reopened_by"] == ("native" if schedule or engine == "seastar" else "seastar") and
              r["checked"] == keys, "recovery")
        info, load = r["info"], r["LOAD"]
        expected = dict(durability="durable", shards=1, reactor=1, keys=keys, cache_mib=4,
                        read_depth=8, profile_get=0, poll_us=0, overlap_reads=1, async_writes=1,
                        group_sets=1, yield_reads=0, rejected_commands=0, reactor_queue_depth=0)
        if schedule:
            expected.update(work_budgets=int(policy == "budget"), yield_reads=int(policy != "inline"),
                            reactor_expired=16)
            for k in ("reactor_read_budget_stops", "reactor_group_budget_stops"):
                check(info[k] >= 0 and (policy == "budget" or info[k] == 0), "budget counters")
            if policy == "budget" and rate == 32000:
                check(min(info["reactor_read_budget_stops"], info["reactor_group_budget_stops"]) > 0,
                      "budgets never exhausted")
            if policy != "inline":
                check(info["async_read_full"] == 0 and info["reactor_read_yields"] > 0, "read batching")
            else:
                check(info["reactor_read_yields"] == 0, "unexpected batching")
            if mix in ("hot", "skewed"):
                check(r["GET_HOT"]["samples"] + r["GET_COLD"]["samples"] == r["GET"]["samples"],
                      "hot population")
        check(all(info[k] == v for k, v in expected.items()), "server options or errors")
        check(0 <= info["reactor_queue_peak"] <= 16 and 0 <= info["async_read_peak"] <= 8,
              "queue bounds")
        check(load["completed"] == n and 0 <= load["in_window"] <= n and load["drain_ns"] >= 0 and
              (load["in_window"] == n) == (load["drain_ns"] == 0), "incomplete client")
        check(min(r["ticks"], r["hz"], r["peak_kib"]) > 0 and
              r["elapsed_ns"] >= seconds * 10**9 + load["drain_ns"], "process metrics")
        check(("SET" in r) == ("SET_SUM" in r) == (not probe), "write workload")
        sets = 0 if probe else r["SET"]["samples"]
        gets = r[label]["samples"]
        check(sets + gets == n, "operation counts")
        check(info["async_commits"] == keys + sets and info["commit_generations"] >= keys + sets and
              info["pages_written"] >= 4 * (keys + sets), "unpublished write")
        if schedule or mix in ("clean", "overload"):
            check(info["checkpoints"] >= 1, "maintenance did not advance")
        else:
            check(info["checkpoints"] == 0, "unexpected checkpoint")
        if probe:
            check(info["commit_generations"] == keys and info["pages_written"] == keys * 4,
                  "unexpected publication")
            check(info["cache_page_misses"] == info["pages_read"] == info["async_gets"] == 0 and
                  info["cache_page_hits"] == (3 * gets if keys else 0), "unexpected I/O")
        else:
            check(0 < info["async_gets"] <= gets and info["pages_read"] > 0 and
                  (sets == 5361 if n == 36000 else sets == 19140), "missing mixed work")
        for op in ([label] if probe else [label, "SET"]):
            data, sums = r[op], r[op + "_SUM"]
            check(0 < data["p50_ns"] <= data["p99_ns"] <= data["p999_ns"] <= data["p9999_ns"]
                  <= data["max_ns"] and sums["elapsed_ns"] == sums["dispatch_ns"] + sums["rtt_ns"],
                  "client timings")
        d = r["DISPATCH"]
        check(d["blocked_ns"] + d["other_ns"] == r[label + "_SUM"]["dispatch_ns"], "dispatch")
        cpu = 1e6 * r["ticks"] / r["hz"] / (n + keys)
        speed = n / (seconds + load["drain_ns"] / 1e9)
        put = "—" if probe else f"{r['SET']['p99_ns']/1000:,.1f}"
        cells = [mix, policy + " " + name[-1], f"{r[label]['p99_ns']/1000:,.1f}",
                 f"{r[label]['p999_ns']/1000:,.1f}", put, f"{load['in_window']:,}", f"{speed:,.0f}",
                 f"{cpu:.2f}", f"{r['peak_kib']/1024:.1f}", str(info["checkpoints"])]
        if schedule:
            blocked = d["blocked_ns"] / r["GET_SUM"]["elapsed_ns"]
            check(0 <= blocked <= 1 and 0 < r["GET"]["rtt_p99_ns"] <= r["GET"]["p99_ns"],
                  "GET wait breakdown")
            cells[5:5] = [f"{r['GET']['rtt_p99_ns']/1000:,.1f}", f"{blocked:.2%}"]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    cli.add_argument("--schedule", action="store_true")
    args = cli.parse_args()
    order = SCHEDULE if args.schedule else ORDER
    data = ([json.loads((args.input / name / "result").read_text()) for name, _, _ in order]
            if args.input.is_dir() else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(data, args.schedule)
    if args.save:
        args.save.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in data))
