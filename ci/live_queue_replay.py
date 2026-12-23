# SPDX-License-Identifier: BUSL-1.1
"""Replay mixed client lanes with optimistic reductions to matched server intervals."""
import argparse
import json
from pathlib import Path

import live_pair
from capture_paths import Gaps, SSD_FLOOR, pollers
from durable_report import check
from get_bounds import portions
from live_capture import NS, percentile
from pcie_queue import union
from read_interval_report import compare
from reply_gaps import Clocks, rate_ceil
from request_delivery import RATE_ERROR
from stream_check import TARGET_NS, fields, verify


def remaining(rtt, outside, span, removed):
    """Lower bound the residual RTT. Round the deduction up and the retained work down."""
    check(0 <= removed <= span and 0 <= outside <= rtt, "invalid service reduction")
    retained = (span-removed)*(100-RATE_ERROR)//100
    result = max(rtt-rate_ceil(removed, 100+RATE_ERROR), outside+retained)
    check(0 <= result <= rtt, "impossible client interval")
    return result


def replay(rows, rate, gaps=None):
    """Keep the measured carry into the capture, client dispatch cost and due times."""
    samples = ([r.sent for r, s in rows], [r.finish for r, s in rows],
               [s.admitted for r, s in rows], [s.ready for r, s in rows], None)
    clock = Clocks(samples, RATE_ERROR)
    checks = [[] for _ in range(4)]
    for r, s in rows:
        if s.probe_start < s.probe_end:
            checks[s.owner].append((s.probe_start, s.probe_end))
    probes = [Gaps(union(owner)) for owner in checks]
    lanes = [None]*20
    workers, _ = pollers(r for r, s in rows)
    nested = ("actual", "probe", "get_queue", "queues", "service", "rtt", "dispatch")
    modes = [*nested, "worker"]
    if gaps is not None:
        modes.append("target")
    hist = {k: [] for k in modes}
    carry = touched = 0
    for r, s in rows:
        due = r.slot * NS // rate
        lane = r.slot % 20
        ready = max(due, r.previous)
        dispatch = r.sent-ready
        if lanes[lane] is None:
            lanes[lane] = dict.fromkeys(modes, r.previous)
            carry += int(r.previous > due)
        ends = lanes[lane]
        check(ends["actual"] == r.previous and dispatch >= 0, "broken lane")
        span = s.ready-s.admitted
        arrival = s.dequeued or s.admitted
        queue = s.issued-arrival
        overlap = probes[s.owner].elapsed(arrival, s.issued) if r.get else 0
        touched += int(overlap > 0)
        _, _, _, outside, rtt = portions(clock, r.sent, r.finish, s.admitted, s.ready)
        cuts = dict(actual=0, probe=overlap, get_queue=queue if r.get else 0,
                    queues=queue, service=span)
        if gaps is not None:
            cuts["target"] = gaps.elapsed(s.admitted, s.ready)
        costs = {k: dispatch+remaining(rtt, outside, span, ns) for k, ns in cuts.items()}
        # Worker intervals are on the client clock. Do not add them to
        # any server discount, as the same pause can affect both sides.
        worker = workers[lane % 2]
        costs["worker"] = r.finish-ready-worker.elapsed(ready, r.finish)
        costs["rtt"] = dispatch
        costs["dispatch"] = dispatch-worker.elapsed(ready, r.sent)
        check(0 <= costs["dispatch"] <= costs["worker"] <= dispatch+rtt, "worker gap accounting")
        for mode, cost in costs.items():
            ends[mode] = max(due, ends[mode]) + cost
            if r.get:
                hist[mode].append(ends[mode]-due)
        check(ends["actual"] == r.finish and all(ends[a] >= ends[b] for a, b in
              zip(nested, nested[1:])), "inconsistent lane replay")
        if gaps is not None:
            check(ends["service"] <= ends["target"] <= r.finish, "invalid target reduction")
    check(hist["actual"], "no recorded GETs")
    totals = {k: dict(p99=percentile(v), late=sum(x >= TARGET_NS for x in v),
                      long=sum(x >= SSD_FLOOR for x in v)) for k, v in hist.items()}
    return dict(gets=len(hist["actual"]), carry=carry, touched=touched, results=totals)


def report(folder, order):
    trials = []
    for trial in compare(folder, order):
        if "paired" not in trial:
            continue
        path = folder/trial["trial"]
        log = path/"stream.txt"
        stream = verify(log)
        with log.open() as lines:
            check(fields(next(lines).split())["poll_workers"] == 2, "need two client pollers")
        rows = []
        gaps = None

        def target(origin, trace):
            nonlocal gaps
            gaps = Gaps((origin+a, origin+b) for a, b, cpu in trace["gaps"])

        pair = live_pair.inspect(path, stream, lambda r, s, parts: rows.append((r, s)), target=target)
        check(pair == trial["paired"], "different matched capture")
        summary = replay(rows, stream["live"]["rate"], gaps)
        check(summary["results"]["actual"]["late"] == sum(w["late"] for w in pair["windows"]),
              "changed deadline count")
        trials.append(dict(trial=trial["trial"], **summary))
    check(trials, "no paired trace")
    return trials


def table(trials):
    lines = ["| Trial | Removed | GET p99 ms | ≥250 µs | ≥47.186 ms |",
             "|---|---|---:|---:|---:|"]
    labels = dict(actual="None", probe="GET queue during probes", get_queue="All GET queues",
                  queues="All GET and SET queues", target="Target gaps during service",
                  worker="Client worker gaps", service="All service", rtt="All round trips",
                  dispatch="Round trips and dispatch gaps")
    for t in trials:
        for k, label in labels.items():
            if k in t["results"]:
                row = t["results"][k]
                lines.append(f'| {t["trial"]} | {label} | {row["p99"]/1e6:.3f} | '
                             f'{row["late"]:,} | {row["long"]:,} |')
    return lines


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order")
    cli.add_argument("--json", action="store_true")
    args = cli.parse_args()
    trials = report(args.folder, args.order)
    print(json.dumps(trials, indent=2) if args.json else "\n".join(table(trials)))
