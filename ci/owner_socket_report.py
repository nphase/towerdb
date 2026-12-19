# SPDX-License-Identifier: BUSL-1.1
"""Verify placement against every scheduled key and compare cold restarts."""
import argparse
from functools import lru_cache
import json
from pathlib import Path
from statistics import median

from reclaim_reads_report import compare
from target_scaling import devices
from cleaning_report import validate as restored
from cycle_ledger import expires, layout, requests, width
from durable_report import check
from pcie_wait import no_prior_wait
from socket_routing import MODES, routing


@lru_cache(maxsize=8)
def workload(commands):
    # Rows are (lane, owner, operation) counts. A different first
    # accepted owner can rotate the ordinary single-socket layout.
    placement = layout(58000)
    counts = [[[0, 0] for _ in range(4)] for _ in range(20)]
    mixed = [[0, 0] for _ in range(4)]
    appended = [0]*4
    for slot, (key, write) in enumerate(requests(58000, commands)):
        lane, owner = slot % 20, placement[key]
        counts[lane][owner][write] += 1
        if write:
            appended[owner] += width(key)+1+int(expires(slot+1))
        if (lane + slot//400) % 4:
            mixed[owner][write] += 1
    return counts, mixed, appended


def check_routes(row, mode):
    plan, routes = row["plan"], row["ROUTES"]
    check(routing(plan, routes)["mode"] == mode, "wrong socket policy")
    counts, mixed, appended = workload(plan["rate"]*plan["seconds"])
    match = [[0, 0] for _ in range(4)]
    if mode == "mixed":
        match = mixed
    elif mode != "local":
        for lane, owners in enumerate(counts):
            if mode == "single":
                check(routes[f"lane{lane}"] == (routes["lane0"] + lane) % 4, "acceptance rotation changed")
            for owner, pair in enumerate(owners):
                if mode == "next" or owner != routes[f"lane{lane}"]:
                    for write in (0, 1):
                        match[owner][write] += pair[write]
    check([routes[f"to{i}"] for i in range(4)] == list(map(sum, match)) and
          (routes["gets"], routes["sets"]) == tuple(map(sum, zip(*match))),
          "destination or operation disagrees with key schedule")
    return appended


def series(rows, rate, seconds):
    order = MODES if seconds == 8 else MODES + MODES[::-1]
    check(len(rows) == len(order), "incomplete comparison")
    base = rows[0]
    for i, (row, mode) in enumerate(zip(rows, order, strict=True), 1):
        check(row["case"] == f"cycle-match-{mode}-{i}" and row["target_cores"] == 1
              and row["status"] == row["end"]["checkpoints"] == 0 and
              row["end"]["ring_start_pct"] == 95, "wrong trial")
        restored(row, plain=True, owner_sockets=(rate, seconds, MODES.index(mode)+1))
        appended = check_routes(row, mode)
        check(row["seed"] == base["seed"] and row["digest"] == base["digest"] and
              row["opening"]["bytes_read"] == base["opening"]["bytes_read"] and
              row["initial"] == base["initial"], "unmatched images or versions")
        # Give each SET an entire extent and each timed SET a tombstone.
        # No foreground or expiry write could have triggered cleaning.
        for initial, added, event, owner, written in zip(
                row["initial"], appended, row["model"], row["end"]["owners"], row["verify_writes"], strict=True):
            check(100*(initial["pages"]+added) < (row["seed"]["pages"]-7)*95, "possible automatic cleaning")
            pending = owner["keys"] - (event["initial"] - event["expired"])
            check(written <= 2*4096*pending, "excess verification traffic")
        reads, writes, flushes, read_us, write_us = devices(row)
        w = no_prior_wait(row)
        windows = row["windows"]
        total = row["GET_SUM"]
        check(total["dispatch_ns"] + total["rtt_ns"] == total["elapsed_ns"] > 0,
              "GET timing mismatch")
        yield dict(prior_pct=100*row["DISPATCH"]["blocked_ns"]/total["elapsed_ns"],
                   seconds_over_1s=sum(w["p99_ns"] >= 1_000_000_000 for w in windows),
                   typical=median(w["p99_ns"] for w in windows)/1e6,
                   worst=max(w["p99_ns"] for w in windows)/1e6,
                   peak=max(w["backlog"] for w in windows),
                   trial=i, mode=mode, forwarded=row["ROUTES"]["gets"]+row["ROUTES"]["sets"],
                   median=row["GET"]["p50_ns"]/1e6, get=row["GET"]["p99_ns"]/1e6,
                   rtt=row["GET"]["rtt_p99_ns"]/1e6, put=row["SET"]["p99_ns"]/1e6,
                   late=w["late_upper"], late_rtt=w["late_lower"], backlog=row["windows"][-1]["backlog"],
                   drain=row["LOAD"]["drain_ns"]/1e6, expired=sum(e["expired"] for e in row["model"]),
                   recovery=sum(row["verify_writes"])//4096, reads=reads, writes=writes, flushes=flushes,
                   read_us=read_us, write_us=write_us)


def tables(trials):
    yield "| Run | Policy | Forwarded | GET p50 ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Drain ms |"
    yield "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in trials:
        yield (f"| {r['trial']} | {r['mode']} | {r['forwarded']:,} | {r['median']:,.3f} | {r['get']:,.3f} | "
               f"{r['rtt']:.3f} | {r['put']:,.3f} | {r['late']:,} | {r['backlog']:,} | {r['drain']:,.3f} |")

    yield ""
    yield "| Run | Prior wait | RTT misses | Median 1 s p99 ms | Worst 1 s p99 ms | Peak backlog | Mean read µs | Mean write µs | Flushes | Recovery pages written |"
    yield "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in trials:
        yield (f"| {r['trial']} | {r['prior_pct']:.2f}% | {r['late_rtt']:,} | {r['typical']:,.3f} | {r['worst']:,.3f} | "
               f"{r['peak']:,} | {r['read_us']:,.1f} | {r['write_us']:,.1f} | "
               f"{r['flushes']:,} | {r['recovery']} |")


def live_tables(trials):
    yield "| Run | Policy | Forwarded | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Backlog | Drain ms | Stale pages | Host writes / payload |"
    yield "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in trials:
        route = r["routing"]
        totals = route["forwarded"]
        yield (f"| {r['trial']} | {route['mode']} | {totals['gets']+totals['sets']:,} | "
               f"{r['p99_ms']:,.3f} | {r['rtt_p99_ms']:,.3f} | {r['set_p99_ms']:,.3f} | "
               f"{r['late']:,} | {r['final_backlog']:,} | {r['drain_ms']:,.3f} | "
               f"{r['settlement']['stale_pages']:,} | {r['controller_write_ratio']:.3f} |")


def load(path):
    if path.is_file():
        return list(map(json.loads, path.read_text().splitlines()))
    files = sorted(path.glob("cycle-match-*/verified.json"), key=lambda f: int(f.parent.name.split("-")[-1]))
    return [json.loads(f.read_text()) for f in files]


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    cli.add_argument("--details", action="store_true")
    cli.add_argument("--live", action="store_true", help="check the settled ULLU comparison")
    args = cli.parse_args()
    if args.live:
        if args.save or args.details:
            cli.error("--live prints the turnover table only")
        print("\n".join(live_tables(compare(args.input, "ULLU", settled=True))))
        raise SystemExit
    rows = load(args.input)
    check(rows, "no completed trials")
    plan = rows[0]["plan"]
    trials = list(series(rows, plan["rate"], plan["seconds"]))
    if args.details:
        for trial in trials:
            print(json.dumps(trial))
    else:
        print("\n".join(tables(trials)))
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
