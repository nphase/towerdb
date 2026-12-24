# SPDX-License-Identifier: BUSL-1.1
"""Intersect owner queue intervals with foreground activity on the same host."""
import argparse
from bisect import bisect_right
import hashlib
import json
from pathlib import Path

from cache_paths import tagged
from durable_report import check
from pcie_trace import REQUEST, verify as verify_trace


def union(intervals):
    """Combine overlapping active requests before charging a queued command."""
    result = []
    for a, b in sorted(intervals):
        check(a <= b, "negative interval")
        if result and result[-1][1] >= a:
            result[-1] = (result[-1][0], max(result[-1][1], b))
        else:
            result.append((a, b))
    return result


def charge(totals, groups, ends, start, stop):
    """Charge only the overlap with each stage of disjoint publications."""
    i = bisect_right(ends, start)
    while i < len(groups) and groups[i][0] < stop:
        points = groups[i]
        for j in range(len(points)-1):
            totals[j] += max(0, min(stop, points[j+1]) - max(start, points[j]))
        i += 1


def uncovered(events, active):
    """Split maintenance at foreground boundaries. Charge foreground first."""
    spans = []
    i = 0
    for kind, points in events:
        for j, (start, stop) in enumerate(zip(points, points[1:])):
            stage = j if kind == "C" else 4+j
            while start < stop:
                while i < len(active) and active[i][1] <= start:
                    i += 1
                end = min(stop, active[i][0]) if i < len(active) else stop
                if start < end:
                    spans.append((start, end, stage))
                if end >= stop:
                    break
                start = active[i][1]
    return spans


def publication_groups(raw, active=None):
    """Collapse followers to one sequence of publication events per owner."""
    commits = [{} for _ in range(4)]
    for x in REQUEST.iter_unpack(raw):
        owner = x[4]
        if active is not None:
            active[owner].append((x[6], x[11]))
        if x[2] == 2:
            # Followers get individual submission stamps, then share all
            # completion boundaries. Use the earliest submission once.
            group = commits[owner]
            prior = group.get(x[11])
            check(not prior or prior[1:] == x[8:12], "inconsistent publication group")
            if not prior or x[7] < prior[0]:
                group[x[11]] = x[7:12]
    groups = [sorted(c.values()) for c in commits]
    check(all(a[-1] <= b[0] for g in groups for a, b in zip(g, g[1:])), "overlapping commits")
    return groups


def analyze(row, trace, raw, *, slices=None):
    digest = hashlib.sha256(raw).hexdigest()
    check(digest == trace["trace_sha256"] and len(raw) == row["LOAD"]["completed"] * REQUEST.size,
          "request file does not match the paired trace")
    active = [[] for _ in range(4)]
    groups = publication_groups(raw,active)
    active = [union(intervals) for intervals in active]
    ends = [[p[-1] for p in g] for g in groups]
    active_ends = [[p[-1] for p in g] for g in active]
    # One row per operation type. Accumulate foreground coverage, never
    # infer which actor caused a wait from overlap alone.
    totals = [dict(queue=0, publication=[0]*4, active=[0]) for _ in range(2)]
    if slices is not None:
        spans = [uncovered(events, intervals)
                 for events, intervals in zip(slices, active, strict=True)]
        span_ends = [[p[1] for p in g] for g in spans]
        for t in totals:
            t["maintenance"] = [0]*8
    for x in REQUEST.iter_unpack(raw):
        op = 1 if x[2] == 4 and tagged(row) else x[2]
        check(op in (1, 2), "unexpected queue operation")
        t = totals[op-1]
        owner, start, stop = x[4], x[16] or x[5], x[6]
        check(start <= stop, "negative queue time")
        t["queue"] += stop-start
        charge(t["publication"], groups[owner], ends[owner], start, stop)
        charge(t["active"], active[owner], active_ends[owner], start, stop)
        if slices is not None:
            i = bisect_right(span_ends[owner], start)
            while i < len(spans[owner]) and spans[owner][i][0] < stop:
                a, b, stage = spans[owner][i]
                t["maintenance"][stage] += min(b, stop) - max(a, start)
                i += 1
    for t in totals:
        t["active"] = t["active"][0]
    return dict(case=row["case"], trace_sha256=digest, commits=list(map(len, groups)),
                GET=totals[0], SET=totals[1])


def verify(row, trace, result):
    verify_trace(row, trace)
    check(result["case"] == row["case"] and result["trace_sha256"] == trace["trace_sha256"],
          "wrong owner recording")
    expected = [e["writes"]-o["joined_sets"] for e, o in zip(row["model"], row["info"]["owners"], strict=True)]
    check(not row["CAPACITY"]["refused"] and result["commits"] == expected, "owner publication counts")
    for op in ("GET", "SET"):
        t = result[op]
        p = t["publication"]
        check(len(p) == 4 and min(p) >= 0 and sum(p) <= t["active"] <= t["queue"]
              and t["queue"] > 0, "owner accounting")
        if "maintenance" in t:
            m = t["maintenance"]
            check(len(m) == 8 and min(m) >= 0 and t["active"] + sum(m) <= t["queue"],
                  "maintenance overlaps foreground")
        if not trace[op]["negative"]:
            check(t["queue"] <= row[op+"_SUM"]["rtt_ns"], "queue exceeds round trips")


def report(rows, traces, results):
    check([r["info"]["scratch_slot"] for r in rows] == [11, 12, 13, 14, 25], "wrong trace order")
    print("| Slot | Op | Queue s | Data s | First flush s | Descriptor s | Last flush s | "
          "Other foreground s | No foreground s | No foreground % |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r, trace, result in zip(rows, traces, results, strict=True):
        verify(r, trace, result)
        for op in ("GET", "SET"):
            t = result[op]
            p = t["publication"]
            remainder = t["queue"] - t["active"]
            values = [t["queue"], *p, t["active"]-sum(p), remainder]
            print(f'| {r["info"]["scratch_slot"]} | {op} | ' +
                  " | ".join(f"{n/1e9:.3f}" for n in values) + f' | {100*remainder/t["queue"]:.1f} |')


def read(path):
    return list(map(json.loads, path.read_text().splitlines()))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs=2, metavar=("SHORT", "MINUTE"))
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    base = Path(__file__).resolve().parents[1]/"docs/results"
    rows = read(base/"gce-cycle-pcie-space.jsonl")[2:6] + read(base/"gce-cycle-pcie-minute.jsonl")
    traces = read(base/"gce-pcie-traces.jsonl") + read(base/"gce-pcie-peaks.jsonl")
    if args.collect:
        for row, trace in zip(rows, traces, strict=True):
            folder = args.collect[int(row["plan"]["seconds"] == 60)]
            result = analyze(row, trace, (folder/row["case"]/"requests.bin").read_bytes())
            verify(row, trace, result)
            print(json.dumps(result, separators=(",", ":")))
    else:
        report(rows, traces, read(args.results))
