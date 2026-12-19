# SPDX-License-Identifier: BUSL-1.1
"""Reconcile paired request and maintenance timelines after a process kill."""
import argparse
import hashlib
import json
from pathlib import Path

import blocked_queue
import pcie_commands
import pcie_queue
import pcie_trace
from cycle_ledger import write_volume
from cycle_report import WIRE_SUITES, validate, wire_order
from durable_report import check
from wire_report import GAP_FIELDS, verify_gaps, verify as verify_wire
from wire_hosts import same_pair


def collect(folder, case=None):
    if case is None:
        case, = wire_order("pcie-minute")
    path = folder/case
    row = json.loads((path/"verified").read_text())
    check(row["case"] == case, "unexpected recording folder")
    name = case.split("-")[1].removeprefix("nativeinline").removeprefix("maint") + case[-1]
    item = dict(run=folder.name if row.get("fixture") else name, row=row)
    if row["plan"].get("poll_gaps"):
        raw = (path/"requests.bin").read_bytes()
        client = (path/"client").read_bytes()
        trace = pcie_trace.analyze(row, raw, client)
        slices = []
        writes = [] if WIRE_SUITES[row["case"]] in ("pcie-commands", "pcie-rotation") else None
        with (path/"observers.bin").open("rb") as f:
            trace["storage"] = pcie_trace.observe(raw, f.fileno(), slices=slices, writes=writes)
            f.seek(0)
            item["observer_sha256"] = hashlib.sha256(f.read()).hexdigest()
        if writes is not None:
            item["commands"] = pcie_commands.analyze(raw, trace["storage"], slices, writes)
        queue = pcie_queue.analyze(row, trace, raw, slices=slices)
        # INFO is sampled after the last reply and before SIGKILL. A
        # maintenance turn can complete between INFO and process loss.
        stop = max(x[12] for x in pcie_trace.REQUEST.iter_unpack(raw))
        counts = []
        for events in slices:
            counts.append([[sum(k == op and points[-1] <= stop for k, points in events),
                            sum(k == op for k, _ in events)] for op in "CE"])
        item.update(trace=trace, queue=queue, counts=counts,
                    tail=blocked_queue.analyze(row, trace, raw, client, slices))
    verify(item)
    return item


def verify(item):
    row = item["row"]
    if WIRE_SUITES[row["case"]] in ("pcie-maintenance", "pcie-commands", "pcie-rotation"):
        verify_wire(row)
    else:
        validate(row, local_maintenance=True)
    write_volume(row)
    check(row["CAPACITY"]["refused"] == 0 and row["checked"] == 58000 and
          row["info"]["pace_reclaim"] in (0, 1), "failed mixed run")
    extra = {"commands", "trace", "queue", "counts", "observer_sha256", "tail"}
    if not row["plan"].get("poll_gaps"):
        check(extra.isdisjoint(item) and all(GAP_FIELDS.isdisjoint(w) for w in row["windows"]),
              "unexpected control diagnostics")
        return
    verify_gaps(row, row["GET_LATE"])
    check(len(bytes.fromhex(item["observer_sha256"])) == 32, "owner recording digest")
    trace, queue = item["trace"], item["queue"]
    pcie_queue.verify(row, trace, queue)
    blocked_queue.verify(row, trace, item["tail"])
    check(("commands" in item) == (WIRE_SUITES[row["case"]] in ("pcie-commands", "pcie-rotation")),
          "unexpected or missing command trace")
    if "commands" in item:
        pcie_commands.verify(item)
    check(trace["storage"]["seconds"] >= 59 and
          all("maintenance" in queue[op] for op in ("GET", "SET")), "incomplete minute")
    for counts, o in zip(item["counts"], row["info"]["owners"], strict=True):
        for (at_stop, total), name in zip(counts, ("ring_async_commits", "expiry_commits"), strict=True):
            check(0 <= at_stop <= o[name] <= total, "owner maintenance commit counts")


def report(items):
    suites = {WIRE_SUITES[i["row"]["case"]] for i in items}
    check(len(suites) == 1, "mixed or empty comparison")
    suite, = suites
    if suite in ("pcie-maintenance", "pcie-commands", "pcie-rotation"):
        rows = [i["row"] for i in items]
        same_pair(rows, required=True)
        check([r["case"] for r in rows] == wire_order(suite) and
              len({r["digest"] for r in rows}) == 1, "incomplete two-host comparison")
    print("| Run | GET p99 ms | RTT p99 ms | Worst second p99 ms | SET queue s | "
          "Foreground s | Cleaning s | Expiry s | Other s |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for item in items:
        verify(item)
        row = item["row"]
        worst = max(w["p99_ns"] for w in row["windows"])
        detail = "– | – | – | – | –"
        if "queue" in item:
            t = item["queue"]["SET"]
            m = t["maintenance"]
            values = [t["queue"], t["active"], sum(m[:4]), sum(m[4:]),
                      t["queue"]-t["active"]-sum(m)]
            detail = " | ".join(f"{n/1e9:.3f}" for n in values)
        print(f'| {item["run"]} | {row["GET"]["p99_ns"]/1e6:.3f} | '
              f'{row["GET"]["rtt_p99_ns"]/1e6:.3f} | {worst/1e6:.3f} | {detail} |')

    traces = [item for item in items if "tail" in item]
    if traces:
        blocked_queue.report(traces)
        if suite in ("pcie-commands", "pcie-rotation"):
            pcie_commands.report(traces)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs="+")
    source.add_argument("--pcie", type=Path)
    source.add_argument("--commands", type=Path)
    source.add_argument("--rotation", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.pcie or args.commands or args.rotation:
        suite = "pcie-rotation" if args.rotation else "pcie-commands" if args.commands else "pcie-maintenance"
        for case in wire_order(suite):
            print(json.dumps(collect(args.pcie or args.commands or args.rotation, case), separators=(",", ":")),
                  flush=True)
    elif args.collect:
        for folder in args.collect:
            print(json.dumps(collect(folder), separators=(",", ":")), flush=True)
    else:
        report(pcie_queue.read(args.results))
