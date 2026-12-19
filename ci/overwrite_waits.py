# SPDX-License-Identifier: BUSL-1.1
"""Measure same-owner overlap of GET queues and old-record checks on the virtual SSD."""
import argparse
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
from lane_replay import METRICS, replay, verify_metrics
from pcie_queue import charge, union
from pcie_trace import REQUEST, durations
from read_path_budget import recordings


def concurrent_reads(checks, reads):
    """Parts of each post-probe interval with at least one outstanding GET."""
    active = union(reads)
    ends = [b for a, b in active]
    pieces = []
    for _, start, stop in checks:
        i = bisect_right(ends, start)
        while i < len(active) and active[i][0] < stop:
            a, b = active[i]
            pieces.append((max(a, start), min(b, stop)))
            i += 1
    return pieces


def coverage(waits, checks, reads):
    checks.sort()
    check(all(a <= b <= c for a, b, c in checks) and
          all(a[-1] <= b[0] for a, b in zip(checks, checks[1:])), "overlapping probes")
    busy = concurrent_reads(checks, reads)
    stops, ends = [x[-1] for x in checks], [x[-1] for x in busy]
    counts = dict(gets=len(waits), checks=len(checks), reads=len(reads), queue_ns=0,
                  long_gets=0, long_ns=0)
    phases, draining = [0, 0], [0]
    for begin, end in waits:
        check(begin <= end, "invalid queue")
        counts["queue_ns"] += end-begin
        if end-begin >= 50000:
            counts["long_gets"] += 1
            counts["long_ns"] += end-begin
            charge(phases, checks, stops, begin, end)
            charge(draining, busy, ends, begin, end)
    return dict(counts, probe_ns=phases[0], staging_ns=phases[1], reading_ns=draining[0])


SCENARIOS = ("observed", "own_probe", "queued_probe", "queued_through_submit")


def reductions(checks, stops, record, cost, spans):
    # Clip only the queued portion of this request. A concurrent GET
    # already doing I/O must keep its own full service time.
    owner = record[4]
    begin, issue = record[16] or record[5], record[6]
    saved = [0, 0]
    charge(saved, checks[owner], stops[owner], begin, issue)
    check(sum(saved) <= spans[2], "overlap exceeds queue")
    own = spans[4]
    return (0, own, own+saved[0], own+sum(saved))


def collect(folder, item):
    raw = (folder/item["row"]["case"]/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == item["trace"]["trace_sha256"], "wrong request recording")
    owners = [([], [], []) for _ in range(4)]
    for r in REQUEST.iter_unpack(raw):
        durations(r)
        waits, checks, reads = owners[r[4]]
        if r[2] == 1:
            waits.append((r[16] or r[5], r[6]))
            if r[7]:
                reads.append((r[7], r[8]))
        elif r[13]:
            checks.append((r[13], r[14], r[7]))
    counts = [coverage(*owner) for owner in owners]
    # The replay matches each server record and client exchange by connection
    # and sequence. Coverage sorted each owner's non-overlapping checks.
    checks = [owner[1] for owner in owners]
    stops = [[c[-1] for c in probes] for probes in checks]
    del raw
    trial = replay(folder, item, SCENARIOS, lambda *args: reductions(checks, stops, *args))
    return dict(trial, owners=counts)


def verify(row, item):
    check(row["case"] == item["row"]["case"] and row["trace_sha256"] == item["trace"]["trace_sha256"],
          "incorrect request identifier")
    fields = "gets checks reads queue_ns long_gets long_ns probe_ns staging_ns reading_ns".split()
    for x, owner, population in zip(row["owners"], item["row"]["info"]["owners"], item["row"]["model"], strict=True):
        check(set(x) == set(fields) and all(type(v) is int and v >= 0 for v in x.values())
              and x["gets"] == population["reads"] and x["reads"] == owner["async_gets"]
              and x["checks"] == owner["probe_reads"] and x["long_gets"] <= x["gets"]
              and x["long_gets"]*50000 <= x["long_ns"] <= x["queue_ns"]
              and x["queue_ns"]-x["long_ns"] <= (x["gets"]-x["long_gets"])*49999
              and x["reading_ns"] <= x["staging_ns"]
              and x["staging_ns"]+x["probe_ns"] <= x["long_ns"], "incorrect probe timing")
    totals = {k: sum(x[k] for x in row["owners"]) for k in fields}
    check(totals["gets"] == 816000 and totals["queue_ns"] == item["queue"]["GET"]["queue"],
          "wrong GET totals")
    verify_metrics(row, item, SCENARIOS, ("own_probe",))
    models = row["scenarios"]
    for high, low in zip(SCENARIOS, SCENARIOS[1:]):
        check(all(models[high][k] >= models[low][k] for k in METRICS), "nonmonotone replay")

    def service(name):
        return models[name]["elapsed_ns"]-models[name]["blocked_ns"]
    short_ns = totals["queue_ns"]-totals["long_ns"]
    for name, measured in (("queued_probe", totals["probe_ns"]),
                           ("queued_through_submit", totals["probe_ns"]+totals["staging_ns"])):
        check(measured <= service("observed")-service(name) <= measured+short_ns, "wrong overlap savings")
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
            print(json.dumps(r, separators=(",", ":")))
        else:
            print(r["case"], totals)
            for name in SCENARIOS:
                model = r["scenarios"][name]
                print(name, model["p99_ns"], model["late"], model["blocked_ns"])
