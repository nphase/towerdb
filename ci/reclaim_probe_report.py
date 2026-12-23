# SPDX-License-Identifier: BUSL-1.1
"""Measure SET time to data submission and verify overlap against independent cleaner events."""
import argparse
from bisect import bisect_right
import json
from pathlib import Path

from admission_report import exact_deadlines
from cycle_report import wire_order
from durable_report import check
from duty_report import capture, stats
from maintenance_report import verify
from pcie_queue import read
from pcie_trace import REQUEST, durations
from wire_hosts import same_pair


def measure(raw, slices, start, stop):
    # Intersect read-only checks with the final stage of the same owner's
    # cleaner. Do not match by wall clock, client timestamps or request rank.
    check(len(slices) == 4 and stop > start, "invalid owner window")
    windows = []
    for events in slices:
        begin, end = [], []
        for kind, points in events:
            if kind == "C":
                a, b = points[-2:]
                check(a <= b and (not end or end[-1] <= a), "unordered cleaner publications")
                begin.append(a)
                end.append(b)
        windows.append((begin, end))
    owners = [dict(probes=0, overlap=0, ready=0, probe_ns=0, shared_ns=0) for _ in slices]
    matches = set()
    queue, prepare, submit = [], [], []
    for x in REQUEST.iter_unpack(raw):
        if x[2] != 2:
            continue
        durations(x)
        owner, arrival, issued, sent = x[4], x[16] or x[5], x[6], x[7]
        check(owner < 4 and start <= arrival <= sent <= stop, "invalid SET owner times")
        queue.append(issued-arrival)
        prepare.append(sent-issued)
        submit.append(sent-arrival)
        a, b = x[13:15]
        if not a:
            continue
        o = owners[owner]
        o["probes"] += 1
        o["probe_ns"] += b-a
        begin, end = windows[owner]
        i = bisect_right(begin, a)-1
        if i >= 0 and a < end[i]:
            check((owner, i) not in matches and end[i] <= sent,
                  "multiple leaders or SET submitted before cleaner completed")
            matches.add((owner, i))
            o["overlap"] += 1
            o["ready"] += int(b < end[i])
            o["shared_ns"] += min(b, end[i])-a
    return dict(span=stop-start, owners=owners, queue=stats(queue),
                prepare=stats(prepare), submit=stats(submit))


def collect(folder, item):
    return dict(case=item["row"]["case"], trace_sha256=item["trace"]["trace_sha256"],
                observer_sha256=item["observer_sha256"], **measure(*capture(folder, item)))


def validate(item, result):
    row = item["row"]
    check(result["case"] == row["case"] and
          result["trace_sha256"] == item["trace"]["trace_sha256"] and
          result["observer_sha256"] == item["observer_sha256"], "wrong paired recording")
    m = row["info"]
    check(len(result["owners"]) == len(m["owners"]) == 4, "missing owners")
    for o, source in zip(result["owners"], m["owners"], strict=True):
        check(0 <= o["ready"] <= o["overlap"] <= o["probes"] == source["probe_reads"] and
              o["overlap"] == source.get("reclaim_probe_reads", 0) and
              o["ready"] == source.get("reclaim_probe_ready", 0), "owner probe counts")
        check(0 <= o["shared_ns"] <= o["probe_ns"] <= result["span"] and
              bool(o["shared_ns"]) == bool(o["overlap"]), "overlap duration")
    q, p, s = (result[k] for k in ("queue", "prepare", "submit"))
    for sample in (q, p, s):
        n = sample["count"]
        check(n == row["SET"]["samples"] and
              0 <= sample["p50"] <= sample["p99"] <= sample["high"] <= result["span"] and
              sample["high"] <= sample["ns"] <= n*sample["high"] and 0 <= sample["ms"] <= n and
              sample["ms"] * 1000000 <= sample["ns"] and
              (sample["ms"] > n//100) == (sample["p99"] >= 1000000), "invalid SET distribution")
    check(q["ns"] == item["queue"]["SET"]["queue"] and q["ns"] + p["ns"] == s["ns"] and
          sum(o["probe_ns"] for o in result["owners"]) <= p["ns"] and
          all(max(q[k], p[k]) <= s[k] for k in ("p50", "p99", "high", "ms")), "SET time balance")


def report(items, details):
    rows = [i["row"] for i in items]
    check([r["case"] for r in rows] == wire_order("pcie-ahead"), "wrong paired order")
    same_pair(rows, required=True)
    check(len({r["digest"] for r in rows}) == len({r["info"]["scratch_device_pages"] for r in rows}) == 1,
          "different workload or storage geometry")
    for item in items:
        verify(item)
    traced = [i for i in items if "trace" in i]
    check(len(details) == len(traced) == 4, "missing probe traces")
    for item, result in zip(traced, details, strict=True):
        validate(item, result)
    print("| Run | Overlap | Trace | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | "
          "Checks started early | Ready before flush | Min free pages |")
    print("|---:|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for i, r in enumerate(rows, 1):
        g, m = r["GET"], r["info"]
        owners = m["owners"]
        mode = "yes" if m["reclaim_probes"] else "no"
        trace = "yes" if "trace" in items[i-1] else "no"
        reads = sum(o.get("reclaim_probe_reads", 0) for o in owners)
        ready = sum(o.get("reclaim_probe_ready", 0) for o in owners)
        print(f'| {i} | {mode} | {trace} | {g["p99_ns"]/1e6:.3f} | {g["rtt_p99_ns"]/1e6:.3f} | '
              f'{r["SET"]["p99_ns"]/1e6:.3f} | {exact_deadlines(r)["late"]:,} | {reads:,} | '
              f'{ready:,} | {min(o["ring_min_free_pages"] for o in owners):,} |')
    print()
    print("| Run | SET queue s | Preparation s | Through submission s | Through submission p99 µs | "
          "At least 1 ms | Overlapping verification s |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for d in details:
        i = wire_order("pcie-ahead").index(d["case"])+1
        shared = sum(o["shared_ns"] for o in d["owners"])
        s = d["submit"]
        print(f'| {i} | {d["queue"]["ns"]/1e9:.3f} | {d["prepare"]["ns"]/1e9:.3f} | '
              f'{s["ns"]/1e9:.3f} | {s["p99"]/1000:,.1f} | {s["ms"]:,} | {shared/1e9:.3f} |')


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
                result = collect(args.recordings, item)
                validate(item, result)
                print(json.dumps(result, separators=(",", ":")), flush=True)
    else:
        report(items, read(args.details))
