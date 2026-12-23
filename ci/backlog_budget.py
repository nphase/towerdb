# SPDX-License-Identifier: BUSL-1.1
"""Rebuild each socket queue with one stage capped, holding all other durations fixed."""
import argparse
import json
from pathlib import Path

from cycle_report import wire_order
from dispatch_report import TARGET
from durable_report import check
from lane_replay import METRICS, replay, verify_metrics
from pcie_queue import read
from serial_backlog import SPACING

CASES = ("observed", "descriptor", "get_io", "outside", "set_queue", "get_queue",
         "queue_spacing", "queue", "queue_io", "zero_queue_io")


def reductions(record, rtt, spans):
    write = record[2] == 2
    wait = spans[2]
    io = 0 if write else spans[5]
    excess = max(wait-TARGET, 0)
    read = max(io-TARGET, 0)
    return (0, max(spans[7]-TARGET, 0), read, max(rtt-sum(spans)-TARGET, 0),
            excess if write else 0, 0 if write else excess, max(wait-SPACING, 0),
            excess, excess+read, wait+io)


def verify(item, trial):
    verify_metrics(trial, item, CASES, ("descriptor", "set_queue"))
    t = trial["scenarios"]
    for a, b in (("queue_spacing", "queue"), ("set_queue", "queue"),
                 ("get_queue", "queue"), ("queue", "queue_io"),
                 ("get_io", "queue_io"), ("queue_io", "zero_queue_io")):
        check(all(t[a][k] >= t[b][k] for k in METRICS), "capping more increased delays")

    def service(name):
        return t[name]["elapsed_ns"]-t[name]["blocked_ns"]

    check(service("get_queue") == service("queue") and
          service("queue_io") == service("get_io")+service("queue")-service("observed"),
          "changed unrelated GET costs")


def report(items, trials):
    check([item["row"]["case"] for item in items] == wire_order("pcie-ahead"), "wrong schedule")
    traced = [(i, item) for i, item in enumerate(items, 1) if "trace" in item]
    check(len(trials) == len(traced) == 4, "missing replay")
    print("| Run | Observed | Descriptor | GET I/O | Outside | SET queue | GET queue | "
          "Both queues at 1.25 ms | Both queues | Both queues and GET I/O | Remove both queues and GET I/O |")
    print("|---:|"+"---:|"*len(CASES))
    for (i, item), trial in zip(traced, trials, strict=True):
        verify(item, trial)
        values = [trial["scenarios"][name]["p99_ns"]/1e6 for name in CASES]
        print(f"| {i} | " + " | ".join(f"{v:.3f}" for v in values) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recordings", type=Path)
    mode.add_argument("--budgets", type=Path)
    args = cli.parse_args()
    items = read(args.results)
    if args.recordings:
        for item in items:
            if "trace" in item:
                result = replay(args.recordings, item, CASES, reductions)
                verify(item, result)
                print(json.dumps(result, separators=(",", ":")), flush=True)
    else:
        report(items, read(args.budgets))
