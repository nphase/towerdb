# SPDX-License-Identifier: BUSL-1.1
"""Bound the part of each GET round trip outside admission through reply readiness."""
import argparse
from array import array
import json
from pathlib import Path

from cycle_ledger import SIZES, layout, requests, width
from dispatch_report import TARGET, percentile
from durable_report import check
from exchange_bounds import load
from pcie_queue import read
from queue_exposure import schedule
from reply_gaps import Clocks

RATE = 5
PARTS = ("before", "work", "after", "outside", "rtt")
WIDTHS = tuple(v for _, v in SIZES)


def portions(clock, start, end, admit, ready):
    """One clock map must satisfy all exchanges, including writes."""
    rtt = end-start
    span = ready-admit
    before = clock.earliest(admit)-start
    after = end-clock.latest(ready)
    work = span*(100-clock.rate)//100
    # The two endpoint minima need not be attained at the same offset.
    # Independently bound their sum using the longest possible service.
    outside = max(before+after, rtt-(span*(100+clock.rate)+99)//100)
    check(0 <= before and 0 <= after and 0 <= work and 0 < rtt and outside+work <= rtt,
          "inconsistent clock bounds")
    return before, work, after, outside, rtt


def later_bound(clock, before, end, admit, stamp, rtt):
    # A send call may finish later than the client receives the reply.
    suffix = max(0, end-clock.latest(stamp))
    return max(before+suffix, rtt-((stamp-admit)*(100+clock.rate)+99)//100)


def route_totals(name, cols):
    n = len(cols[0])
    check(n > 0 and all(len(c) == n for c in cols), "missing delivery intervals")
    result = dict(route=name, count=n)
    for key, col in zip(("ready", "received", "sent"), cols, strict=True):
        result[key] = dict(late=sum(v >= TARGET for v in col), p99=sorted(col)[n-1-n//100])
    return result


def summarize(size, cols):
    n = len(cols[0])
    check(n > 0 and len(cols) == len(PARTS) and all(len(c) == n for c in cols),
          "invalid group")
    out = dict(size=size, count=n)
    for name, col in zip(PARTS, cols, strict=True):
        ordered = sorted(col)
        out[name] = dict(late=sum(x >= TARGET for x in ordered),
                         p99=ordered[n-1-n//100], ns=sum(ordered))
        if name == "rtt":
            out["histogram"] = percentile(ordered, 9900)
    return out


def collect(folder, item):
    received = array("q")
    samples, _, _, origins = load(folder, item, receive_times=received)
    clock = Clocks(samples, RATE)
    owners = layout(58000)
    routes = {name: [array("Q") for _ in range(3)] for name in ("local", "forwarded")}
    cols = {v: [array("Q") for _ in PARTS] for v in WIDTHS}
    for slot, ((key, write), start, end, admit, ready, sent, returned) in enumerate(zip(
            requests(58000, 960000), *samples, received, strict=True)):
        if write:
            continue
        values = portions(clock, start, end, admit, ready)
        name = "local" if origins[slot%20] == owners[key] else "forwarded"
        a = later_bound(clock, values[0], end, admit, returned, values[4])
        b = later_bound(clock, values[0], end, admit, sent, values[4])
        check(values[0] <= b <= a <= values[3] and (name != "local" or a == values[3]),
              "inconsistent return path")
        for col, ns in zip(routes[name], (values[3], a, b), strict=True):
            col.append(ns)
        for col, ns in zip(cols[WIDTHS[width(key)]], values, strict=True):
            col.append(ns)
    groups = [summarize(v, cols[v]) for v in WIDTHS]
    groups.append(summarize(0, [sum((cols[v][i] for v in WIDTHS), array("Q"))
                                for i in range(len(PARTS))]))
    out = {k: item["trace"][k] for k in ("case", "client_sha256", "trace_sha256")}
    out.update(rate=RATE, groups=groups, routes=[route_totals(k, v) for k, v in routes.items()])
    verify(item, out)
    return out


def verify(item, record):
    row, trace = item["row"], item["trace"]
    check(record["rate"] == RATE and all(record[k] == trace[k] for k in
          ("case", "client_sha256", "trace_sha256")), "different endpoints")
    groups = record["groups"]
    check([g["size"] for g in groups] == [*WIDTHS, 0], "wrong key classes")
    for g in groups:
        ref = row["GET_"+str(g["size"]) if g["size"] else "GET"]
        n = g["count"]
        check(n == ref["samples"] and g["histogram"] == ref["rtt_p99_ns"] and
              g["rtt"]["p99"] <= g["histogram"], "different client distribution")
        for key in PARTS:
            d = g[key]
            check(set(d) == {"late", "p99", "ns"} and
                  all(type(v) is int and v >= 0 for v in d.values()) and
                  (d["p99"] >= TARGET) == (d["late"] > n//100) and
                  d["late"] <= n and d["ns"] >= max(d["late"]*TARGET, d["p99"]*(1+n//100)),
                  "invalid deadline counts")
        for k in ("late", "p99", "ns"):
            check(max(g["before"][k], g["after"][k]) <= g["outside"][k] <= g["rtt"][k]
                  and g["work"][k] <= g["rtt"][k], "invalid partial times")
        check(g["before"]["ns"]+g["after"]["ns"] <= g["outside"]["ns"]
              <= g["rtt"]["ns"]-g["work"]["ns"], "overlapping work")
    *sizes, total = groups
    check(total["rtt"]["late"] == sum(trace["budget"].values()) and
          total["rtt"]["ns"] == row["GET_SUM"]["rtt_ns"], "wrong totals")
    routes = record["routes"]
    check([r["route"] for r in routes] == ["local", "forwarded"] and
          sum(r["count"] for r in routes) == total["count"] and
          sum(r["ready"]["late"] for r in routes) == total["outside"]["late"]
          and routes[0]["ready"] == routes[0]["received"], "inconsistent return totals")
    for r in routes:
        n = r["count"]
        check(type(n) is int and n > 0, "missing route")
        for name in ("ready", "received", "sent"):
            t = r[name]
            check(set(t) == {"late", "p99"} and
                  all(type(v) is int and v >= 0 for v in t.values()) and t["late"] <= n and
                  (t["late"] > n//100) == (t["p99"] >= TARGET), "invalid route summary")
        for k in ("late", "p99"):
            check(r["sent"][k] <= r["received"][k] <= r["ready"][k], "invalid delivery order")
    for key in PARTS:
        for k in ("late", "ns"):
            check(sum(g[key][k] for g in sizes) == total[key][k], "bad width totals")


def report(items, records):
    trials = schedule(items)
    check(len(trials) == len(records), "missing bounds")
    print("| Run | Nominal bytes | GETs | Before ≥250 µs | Work ≥250 µs | After ≥250 µs | "
          "Before + after ≥250 µs | Outside p99 µs | RTT p99 µs |")
    print("|"+"---:|"*9)
    for (i, item), rec in zip(trials, records, strict=True):
        verify(item, rec)
        for g in rec["groups"]:
            counts = " | ".join(f'{g[k]["late"]:,}' for k in PARTS[:-1])
            print(f'| {i} | {g["size"] or "all"} | {g["count"]:,} | {counts} | '
                  f'{g["outside"]["p99"]/1000:,.1f} | {g["rtt"]["p99"]/1000:,.1f} |')

    print()
    print("| Run | Route | GETs | Ready | At socket owner | Send returned |")
    print("|---:|---|---:|---:|---:|---:|")
    for (i, _), rec in zip(trials, records, strict=True):
        for r in rec["routes"]:
            cells = " | ".join(f'{r[k]["late"]:,} / {r[k]["p99"]/1000:,.1f}'
                               for k in ("ready", "received", "sent"))
            print(f'| {i} | {r["route"]} | {r["count"]:,} | {cells} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recordings", type=Path)
    mode.add_argument("--bounds", type=Path)
    args = cli.parse_args()
    items = read(args.results)
    if args.recordings:
        for _, item in schedule(items):
            print(json.dumps(collect(args.recordings, item), separators=(",", ":")), flush=True)
    else:
        report(items, read(args.bounds))
