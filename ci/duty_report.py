# SPDX-License-Identifier: BUSL-1.1
"""Measure which SETs reached an owner during a cleaner turn, using one clock."""
import argparse
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path

from admission_report import exact_deadlines
from cycle_report import wire_order
from durable_report import check
from maintenance_report import verify
from owner_watch import snapshot
from pcie_queue import read
from pcie_trace import REQUEST
from wire_hosts import same_pair


def stats(sample):
    """Nearest ranks of the exact nanosecond values, including zeros."""
    sample.sort()
    n = len(sample)
    check(n > 0 and sample[0] >= 0, "invalid time sample")
    return dict(count=n, ns=sum(sample), p50=sample[(n-1)//2], p99=sample[n-1-n//100],
                high=sample[-1], ms=n-bisect_right(sample, 999999))


def exposure(raw, slices, start, stop):
    # Each owner can run at most one maintenance turn at a time. Clip to
    # the common observation window. Never subtract client timestamps.
    check(stop > start and len(slices) == 4, "invalid measurement window")
    clean, elapsed, gaps = [], [], []
    for events in slices:
        begin, end = [], []
        for kind, points in events:
            if kind != "C":
                continue
            a, b = max(start, points[0]), min(stop, points[-1])
            if b <= a:
                continue
            if end:
                gaps.append(a-end[-1])
            begin.append(a)
            end.append(b)
            elapsed.append(b-a)
        clean.append((begin, end))
    wait = [[], []]
    hits = [0, 0]
    residual = [0, 0]
    for x in REQUEST.iter_unpack(raw):
        op, owner, arrival, issued = x[2]-1, x[4], x[16] or x[5], x[6]
        check(op in (0, 1) and 0 <= owner < 4 and start <= arrival <= issued <= stop,
              "invalid owner arrival")
        wait[op].append(issued-arrival)
        begin, end = clean[owner]
        i = bisect_right(begin, arrival)-1
        if i >= 0 and arrival < end[i]:
            hits[op] += 1
            residual[op] += min(issued, end[i])-arrival
    result = dict(span=stop-start, cleaner=stats(elapsed), gaps=stats(gaps))
    for i, op in enumerate(("GET", "SET")):
        result[op] = dict(**stats(wait[i]), during=hits[i], residual=residual[i])
    return result


def capture(folder, item):
    case = item["row"]["case"]
    path = folder/case
    raw = (path/"requests.bin").read_bytes()
    trace = sha256(raw).hexdigest()
    check(trace == item["trace"]["trace_sha256"], "different request capture")
    start = min(x[5] for x in REQUEST.iter_unpack(raw))
    stop = max(x[12] for x in REQUEST.iter_unpack(raw))
    slices = []
    with (path/"observers.bin").open("rb") as f:
        digest = sha256(f.read()).hexdigest()
        check(digest == item["observer_sha256"], "different maintenance capture")
        snapshot(f.fileno(), 4, start, stop-start, timing=True, slices=slices)
    return raw, slices, start, stop


def collect(folder, item):
    result = exposure(*capture(folder, item))
    return dict(case=item["row"]["case"], trace_sha256=item["trace"]["trace_sha256"],
                observer_sha256=item["observer_sha256"], **result)


def validate(item, data):
    row = item["row"]
    check(data["case"] == row["case"] and data["trace_sha256"] == item["trace"]["trace_sha256"]
          and data["observer_sha256"] == item["observer_sha256"], "wrong paired capture")
    for key in ("GET", "SET", "cleaner", "gaps"):
        q = data[key]
        n = q["count"]
        check(n > 0 and 0 <= q["p50"] <= q["p99"] <= q["high"] <= data["span"]
              and q["high"] <= q["ns"] <= n*q["high"] and 0 <= q["ms"] <= n
              and q["ms"]*1000000 <= q["ns"] and (q["ms"] > n//100) == (q["p99"] >= 1000000),
              "inconsistent distribution")
        if key in ("GET", "SET"):
            check(n == row[key]["samples"] and q["ns"] == item["queue"][key]["queue"]
                  and 0 <= q["during"] <= n and 0 <= q["residual"] <= q["ns"],
                  "queue sum or overlap")
    # Every owner has cleaner activity in this workload, so each contributes
    # one fewer gap than the number of complete or clipped cleaner turns.
    check(data["cleaner"]["count"] == data["gaps"]["count"]+4 and
          data["cleaner"]["count"] <= sum(c[0][1] for c in item["counts"]) and
          data["cleaner"]["ns"]+data["gaps"]["ns"] <= 4*data["span"], "cleaner occupancy")


def report(items, details):
    rows = [i["row"] for i in items]
    check([r["case"] for r in rows] == wire_order("pcie-duty"), "wrong duty schedule")
    same_pair(rows, required=True)
    check(len({r["digest"] for r in rows}) == len({r["info"]["scratch_device_pages"] for r in rows}) == 1,
          "changed workload or device geometry")
    traced = [i for i in items if "trace" in i]
    check(len(traced) == len(details) == 4, "missing traces")
    for item in items:
        verify(item)
    for item, data in zip(traced, details, strict=True):
        validate(item, data)
    print("| Run | Target | Trace | GET p99 µs | GET RTT p99 µs | SET p99 µs | Late GETs | "
          "Cleaner commits | Early starts | Min free pages |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for i, r in enumerate(rows, 1):
        g, m = r["GET"], r["info"]
        owners = m["owners"]
        duty = m["reclaim_duty_pct"]
        target = f"{duty}%" if duty else "Default"
        early = sum(o.get("ring_reclaim_pressure", 0) for o in owners)
        trace = "yes" if "trace" in items[i-1] else "no"
        print(f'| {i} | {target} | {trace} | {g["p99_ns"]/1000:,.1f} | {g["rtt_p99_ns"]/1000:,.1f} | '
              f'{r["SET"]["p99_ns"]/1000:,.1f} | {exact_deadlines(r)["late"]:,} | {m["checkpoints"]:,} | '
              f'{format(early, ",") if duty else "–"} | {min(o["ring_min_free_pages"] for o in owners):,} |')
    print()
    print("| Run | Cleaning share | Median gap µs | GET queue p99 µs | SET queue p99 µs | "
          "SETs arriving during cleaning | SET queue s | Within initial cleaner turn s |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for d in details:
        i = wire_order("pcie-duty").index(d["case"])+1
        s = d["SET"]
        print(f'| {i} | {d["cleaner"]["ns"]/(4*d["span"]):.2%} | {d["gaps"]["p50"]/1000:,.1f} | '
              f'{d["GET"]["p99"]/1000:,.1f} | {s["p99"]/1000:,.1f} | {s["during"]:,} | '
              f'{s["ns"]/1e9:.3f} | {s["residual"]/1e9:.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recordings", type=Path)
    mode.add_argument("--details", type=Path)
    args = cli.parse_args()
    items = read(args.results)
    if args.recordings:
        for item in items:
            if "trace" in item:
                data = collect(args.recordings, item)
                validate(item, data)
                print(json.dumps(data, sort_keys=True), flush=True)
    else:
        report(items, read(args.details))
