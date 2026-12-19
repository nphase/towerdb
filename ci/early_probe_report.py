# SPDX-License-Identifier: BUSL-1.1
"""Measure overwrite checks delayed by reads and verify a matched local comparison."""
import argparse
from bisect import bisect_right
from hashlib import sha256
from itertools import accumulate
import json
from pathlib import Path

from clock_bounds import bounds
from cycle_report import early_probe_order, validate
from durable_report import check
from group_probe_report import deadlines, verify_runs
from pcie_trace import REQUEST, durations
from phase_timing import BASE, NS
from read_path_budget import recordings


def concurrent(reads, checks):
    """Time until every GET already submitted at dequeue has reported data."""
    reads = sorted(reads)
    starts = [a for a, _ in reads]
    ends = list(accumulate((b for _, b in reads), max))
    result = dict(checks=len(checks), active=0, queue_ns=0, probe_ns=0, overlap_ns=0)
    for enter, issue, duration in checks:
        check(enter <= issue and duration >= 0, "invalid overwrite timing")
        n = bisect_right(starts, enter)
        remaining = max(0, ends[n-1]-enter) if n else 0
        result["active"] += remaining > 0
        result["queue_ns"] += issue-enter
        result["probe_ns"] += duration
        result["overlap_ns"] += min(remaining, issue-enter, duration)
    return result


def collect_cloud(root, item):
    raw = (root/item["row"]["case"]/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == item["trace"]["trace_sha256"], "wrong server trace")
    reads, checks = [list() for _ in range(4)], [list() for _ in range(4)]
    for record in REQUEST.iter_unpack(raw):
        durations(record)
        owner = record[4]
        if record[2] == 1 and record[7]:
            reads[owner].append((record[7], record[8]))
        if record[13]:
            checks[owner].append((record[16] or record[5], record[6], record[14]-record[13]))
    result = dict(case=item["row"]["case"], trace_sha256=item["trace"]["trace_sha256"],
                  owners=[dict(concurrent(r, w), reads=len(r)) for r, w in zip(reads, checks)])
    verify_cloud(result, item)
    return result


def verify_cloud(row, item):
    check(row["case"] == item["row"]["case"] and row["trace_sha256"] == item["trace"]["trace_sha256"],
          "wrong recording")
    for record, counts in zip(row["owners"], item["row"]["info"]["owners"], strict=True):
        check(set(record) == {"checks", "active", "queue_ns", "probe_ns", "overlap_ns", "reads"}
              and all(type(v) is int and v >= 0 for v in record.values())
              and record["checks"] == counts["probe_reads"] and record["reads"] == counts["async_gets"]
              and 0 <= record["active"] <= record["checks"]
              and 0 <= record["overlap_ns"] <= min(record["queue_ns"], record["probe_ns"]),
              "inconsistent overlap or read counts")


def clock_gaps(row, folder):
    # The clock sampler sleeps for 5 ms between samples on a separate CPU.
    # Measure gaps between samples, without assigning a cause to the delay.
    samples = json.loads((folder/"clocks").read_text())
    check(bounds(samples) == row["clocks"], "wrong sampler")
    begin = row["schedule_ns"]
    result = [[0, 0] for _ in row["windows"]]
    for prior, current in zip(samples, samples[1:]):
        left, right = prior[2]-begin, current[0]-begin
        i = left//NS
        if 0 <= i < len(result) and right-left > result[i][1]-result[i][0]:
            result[i] = [left, right]
    return result


def phase(row, folder=None):
    begin = row["schedule_ns"]
    gaps = row["clock_gaps"]
    if folder:
        check(gaps == clock_gaps(row, folder), "clock intervals changed")
    previous = 0
    for n, (left, right) in enumerate(gaps):
        check(left//NS == n and previous <= left < right <= row["elapsed_ns"], "wrong sample gap")
        previous = right
    check(len(gaps) == len(row["windows"]) == 60 and begin > 0, "missing sample window")
    # Prediction from the separate CPU-only controls. Use the same guest
    # monotonic clock. For a new host the phase need not have any meaning.
    center = (BASE-begin) % (60*NS)
    index = center//NS
    left, right = gaps[index]
    peak = max(row["windows"], key=lambda w: w["p99_ns"])
    return index+1, right-left, peak["second"], peak["p99_ns"]


def inspect(row):
    validate(row)
    data = row["info"]
    count = 0
    for o in data["owners"]:
        for name in ("early_probe_reads", "early_probe_cached"):
            check((name in o) == bool(data["early_probes"]), "early counter presence")
        if data["early_probes"]:
            check(o["early_probe_cached"] == 0 and 0 < o["early_probe_reads"] <= o["probe_reads"],
                  "early check accounting")
            count += o["early_probe_reads"]
    return count, deadlines(row)


def report(rows, logs=None, delay=False):
    verify_runs(rows, early_probe_order(delay), logs)
    for r in rows:
        count, marks = inspect(r)
        if delay:
            print("phase", *phase(r, logs/r["case"] if logs else None))
        g = r["GET"]
        w = sorted(window["p99_ns"] for window in r["windows"])
        print(r["case"], count, sum(o["probe_reads"] for o in r["info"]["owners"]),
              g["p99_ns"], g["rtt_p99_ns"], r["SET"]["p99_ns"], w[29], w[-1],
              marks["late"], marks["missed_seconds"], r["CAPACITY"]["refused"], r["checked"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    for name in ("--collect", "--results", "--collect-cloud", "--cloud"):
        source.add_argument(name, type=Path)
    parser.add_argument("--logs", type=Path)
    parser.add_argument("--delay", action="store_true")
    a = parser.parse_args()
    if a.collect_cloud:
        for record in recordings(rotation=True):
            print(json.dumps(collect_cloud(a.collect_cloud, record), separators=(",", ":")))
    elif a.cloud:
        rows = list(map(json.loads, a.cloud.read_text().splitlines()))
        for row, record in zip(rows, recordings(rotation=True), strict=True):
            verify_cloud(row, record)
            print(row["case"], {k: sum(o[k] for o in row["owners"]) for k in row["owners"][0]})
    elif a.collect:
        for case in early_probe_order(a.delay):
            row = json.loads((a.collect/case/"verified.json").read_text())
            check(row["case"] == case, "wrong folder")
            if a.delay:
                row["clock_gaps"] = clock_gaps(row, a.collect/case)
                phase(row)
            inspect(row)
            print(json.dumps(row, separators=(",", ":")))
    else:
        report(list(map(json.loads, a.results.read_text().splitlines())), a.logs, a.delay)
