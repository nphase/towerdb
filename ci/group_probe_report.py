# SPDX-License-Identifier: BUSL-1.1
"""Compare queued SET verification at identical arrival times and group limits."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from cycle_report import group_probe_order, validate
from durable_report import check
from fill_report import read

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from stream_check import DeadlineCounts


def inspect(r):
    validate(r)
    enabled = r["info"]["group_probes"]
    reads = used = joined = 0
    for o in r["info"]["owners"]:
        joined += o["joined_sets"]
        for k in ("group_probe_reads", "group_probe_cached", "group_probe_joins"):
            check((k in o) == bool(enabled), "unexpected follower counters")
        if enabled:
            issued = o["group_probe_reads"]
            check(o["group_probe_cached"] == 0 and
                  0 <= o["group_probe_joins"] <= min(issued, o["joined_sets"])
                  and 0 <= issued <= 6*o["probe_reads"], "follower coverage")
            reads += issued
            used += o["group_probe_joins"]
    check(not enabled or reads >= used > 0, "no grouped reads exercised")
    return deadlines(r), joined, reads, used


def deadlines(r):
    counts = DeadlineCounts()
    for w in r["windows"]:
        counts.add(w)
    d = counts.summary(r["GET"])
    check(d["late"] == sum(r["GET_LATE"][k] for k in
                           ("both", "dispatch_only", "rtt_only", "combined")), "deadline mismatch")
    return d


def verify_runs(rows, order, logs):
    check([r["case"] for r in rows] == order, "trial identity or order")
    for r in rows:
        h = r["sha256"]
        check(set(h) == {"client", "towerd", "latency"} and
              all(re.fullmatch(r"[a-f0-9]{64}", s) for s in h.values()), "missing digests")
        clocks = r["clocks"]
        check(clocks["samples"] > 1 and clocks["duration_ns"] > 0 and
              min(clocks[k] for k in ("widest_ns", "forward_ns", "backward_ns")) >= 0,
              "invalid clock bounds")
        if logs:
            from clock_bounds import bounds
            path = logs/r["case"]
            check(bounds(json.loads((path/"clocks").read_text())) == clocks, "changed clock bounds")
            data = read(path)
            versions = data.pop("VERSIONS")
            count = r["plan"]["keys"]
            check(set(versions) == {f"k{i}" for i in range(count)}, "incomplete version log")
            encoded = b"".join(versions[f"k{i}"].to_bytes(8, "little") for i in range(count))
            check(hashlib.sha256(encoded).hexdigest() == r["digest"], "client version mismatch")
            check(all(r[k] == v for k, v in data.items()) and
                  hashlib.sha256((path/"client").read_bytes()).hexdigest() == h["client"],
                  "original log mismatch")
    for k in ("towerd", "latency", "client"):
        check(len({r["sha256"][k] for r in rows}) == (len(order) if k == "client" else 1),
              "changed binary or reused log")


def report(rows, logs=None):
    verify_runs(rows, group_probe_order(), logs)
    results = [inspect(r) for r in rows]
    print("| Follower reads | GET p50 µs | GET p99 µs | GET p99.9 ms | Send to reply p99 µs | "
          "SET p99 µs | Late GETs | Missed seconds | Peak backlog | Refused |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, (d, _, _, _) in zip(rows, results):
        g = r["GET"]
        label = "Parallel" if r["info"]["group_probes"] else "Serial"
        print(f'| {label} | {g["p50_ns"]/1e3:,.1f} | {g["p99_ns"]/1e3:,.1f} | '
              f'{g["p999_ns"]/1e6:,.3f} | {g["rtt_p99_ns"]/1e3:,.1f} | '
              f'{r["SET"]["p99_ns"]/1e3:,.1f} | {d["late"]:,} | {d["missed_seconds"]} | '
              f'{max(w["backlog"] for w in r["windows"]):,} | {r["CAPACITY"]["refused"]:,} |')
    print()
    print("| Follower reads | Joined SETs | Parallel reads | Reused checks | Unused checks | "
          "Leader reads | Cleaning commits | Recovered keys checked | Clock forward µs | Clock back µs |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, (_, joined, reads, used) in zip(rows, results):
        m = r["info"]
        label = "Parallel" if m["group_probes"] else "Serial"
        print(f'| {label} | {joined:,} | {reads:,} | {used:,} | {reads-used:,} | '
              f'{sum(o["probe_reads"] for o in m["owners"]):,} | {m["checkpoints"]:,} | {r["checked"]:,} | '
              f'{r["clocks"]["forward_ns"]/1000:,.1f} | {r["clocks"]["backward_ns"]/1000:,.1f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("data", type=Path)
    cli.add_argument("--logs", type=Path)
    args = cli.parse_args()
    report([json.loads(line) for line in args.data.read_text().splitlines()], args.logs)
