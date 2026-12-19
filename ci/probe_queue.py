# SPDX-License-Identifier: BUSL-1.1
"""Measure GETs already waiting at their owner when a SET probe begins."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from cycle_ledger import stream, layout
from durable_report import check
from pcie_trace import REQUEST, durations
from read_path_budget import recordings


def window(requests, depth):
    # Local admission and inbox dequeue use the same owner's clock. Remove
    # already issued requests and inspect the remainder in arrival order.
    requests.sort()
    candidates = sorted((t, end, key) for _, _, _, key, t, end in requests if t)
    pending = []
    pos = 0
    values = dict(checks=len(candidates), with_get=0, waiting=0, prefix=0,
                  wait_ns=0, overlap_ns=0, prefix_ns=0)
    for begin, done, leader in candidates:
        while pos < len(requests) and requests[pos][0] <= begin:
            if requests[pos][1] > begin:
                pending.append(requests[pos])
            pos += 1
        pending = [r for r in pending if r[1] > begin]
        check(len(pending) <= 20, "more pending requests than sockets")
        allowed = depth-1
        for _, issue, write, key, *_ in pending:
            if write or key == leader:
                allowed = 0
            if write:
                continue
            overlap = min(issue, done)-begin
            values["waiting"] += 1
            values["wait_ns"] += issue-begin
            values["overlap_ns"] += overlap
            if allowed:
                values["with_get"] += allowed == depth-1
                values["prefix"] += 1
                values["prefix_ns"] += overlap
                allowed -= 1
    return values


def collect(folder, item):
    raw = (folder/item["row"]["case"]/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == item["trace"]["trace_sha256"], "wrong request recording")
    owners = [[] for _ in range(4)]
    schedule = stream(58000, 960000)
    assigned = layout(58000)
    for r in REQUEST.iter_unpack(raw):
        durations(r)
        key, write = schedule[r[1]*20+r[0]-1]
        check(r[2] == 1+write and assigned[key] == r[4], "incorrect owner or command")
        owners[r[4]].append((r[16] or r[5], r[6], write, key, r[13], r[14]))
    return dict(case=item["row"]["case"], trace_sha256=item["trace"]["trace_sha256"],
                owners=[window(owner, item["row"]["info"]["read_depth"]) for owner in owners])


def verify(row, item):
    check(row["case"] == item["row"]["case"] and row["trace_sha256"] == item["trace"]["trace_sha256"],
          "incorrect request identifier")
    names = "checks with_get waiting prefix wait_ns overlap_ns prefix_ns".split()
    for x, owner in zip(row["owners"], item["row"]["info"]["owners"], strict=True):
        check(set(x) == set(names) and all(type(v) is int and v >= 0 for v in x.values())
              and x["checks"] == owner["probe_reads"]
              and x["with_get"] <= x["checks"] and x["with_get"] <= x["prefix"] <= x["waiting"]
              and x["prefix"] <= x["with_get"]*(item["row"]["info"]["read_depth"]-1)
              and x["prefix_ns"] <= x["overlap_ns"] <= x["wait_ns"], "wrong queued read counts")
    totals = {k: sum(x[k] for x in row["owners"]) for k in names}
    check(totals["overlap_ns"] <= item["queue"]["GET"]["queue"], "overlap exceeds queue")
    return totals


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    traces = recordings(rotation=True)
    rows = ((collect(args.collect, item) for item in traces) if args.collect
            else map(json.loads, args.results.read_text().splitlines()))
    for r, item in zip(rows, traces, strict=True):
        totals = verify(r, item)
        if args.collect:
            print(json.dumps(r, separators=(",", ":")), flush=True)
        else:
            print(r["case"], totals)
