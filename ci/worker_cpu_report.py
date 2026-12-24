# SPDX-License-Identifier: BUSL-1.1
"""Where did a ready live GET wait for the client polling thread?"""
import argparse
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from live_pair import NS, ROW, Row, read_data, size
from capture_paths import Gaps
from durable_report import check
from live_capture import CPU, cpu_mode
from read_interval_report import compare
from stream_check import TARGET_NS, fields, verify


class Poller:
    """Use every retained gap on this poller, even if another lane recorded it."""
    def __init__(self, gaps):
        self.gaps = sorted(gaps)
        self.ends = [end for begin, end, cpu in self.gaps]
        last = 0
        for begin, end, cpu in self.gaps:
            check(last <= begin < end and end-begin >= TARGET_NS and (cpu is None or cpu >= 0),
                  "invalid poller interval")
            last = end

    def inside(self, start, stop):
        i = bisect_right(self.ends, start)
        wall = off = 0
        while i < len(self.gaps) and self.gaps[i][0] < stop:
            a, b, cpu = self.gaps[i]
            ns = min(stop, b)-max(start, a)
            wall += ns
            # Even a one-sided overlap pays the entire outside CPU bracket.
            if cpu is not None:
                off += max(0, ns-cpu)
            i += 1
        check(0 <= off <= wall <= stop-start, "invalid clipped worker interval")
        return wall, off


def dispatch(rows, rate, cpu):
    if cpu is not None:
        check(len(cpu) == len(rows), "missing CPU bounds")
    groups = [[], []]
    for i, r in enumerate(rows):
        if r.worker_end-r.worker_start >= TARGET_NS:
            groups[r.slot % 2].append((r.worker_start, r.worker_end, cpu[i] if cpu is not None else None))
    pollers = [Poller(group) for group in groups]
    # Only the longest attempt of each captured command is known.
    # Attempts on a single poller must be disjoint, even across sockets.
    calls = []
    for worker in range(2):
        visits = [r for r in rows if r.slot%2 == worker and r.inside_end > r.inside_start]
        Gaps((r.inside_start, r.inside_end) for r in visits)  # Also check across GET and SET.
        calls.append([Gaps((r.inside_start, r.inside_end) for r in visits if r.get == kind)
                      for kind in (0, 1)])
    totals = Counter(gets=0, late=0, after=0, gap=0, wait=0, wall=0, other=0, get_ns=0, set_ns=0)
    if cpu is not None:
        totals.update(off=0, inactive=0)
    for r in rows:
        if not r.get:
            continue
        totals["gets"] += 1
        ready = max(r.slot * NS // rate, r.previous)
        available = max(ready, r.prepared)
        check(r.sent >= available, "sent before prepared")
        totals["late"] += r.sent-ready >= TARGET_NS
        if r.sent-available < TARGET_NS:
            continue
        totals["after"] += 1
        wall, off = pollers[r.slot % 2].inside(available, r.sent)
        # This lane's previous reply is complete and its next send
        # hasn't started, so any overlapping attempt is on another lane.
        write, read = (group.elapsed(available, r.sent) for group in calls[r.slot % 2])
        check(write+read <= r.sent-available, "double-counted worker attempts")
        totals["other"] += write+read >= TARGET_NS
        totals["get_ns"] += read
        totals["set_ns"] += write
        totals["gap"] += wall >= TARGET_NS
        totals["wait"] += r.sent-available
        totals["wall"] += wall
        if cpu is not None:
            totals["inactive"] += off >= TARGET_NS
            totals["off"] += off
    return dict(totals)


def report(folder, order):
    result = []
    for trial in compare(folder, order):
        if "paired" not in trial:
            continue
        log = folder/trial["trial"]/"stream.txt"
        with log.open() as f:
            check(fields(next(f).split())["poll_workers"] == 2, "expected two client workers")
        stream = verify(log)
        trace = stream["capture"]
        n, cpu = trace["rows"], cpu_mode(trace)
        data = read_data(log, n, cpu)
        check(sha256(data).hexdigest() == trace["sha256"] == trial["paired"]["client_sha256"],
              "changed client stream")
        rows = [Row(*r) for r in ROW.iter_unpack(memoryview(data)[:size(n)])]
        bounds = [v for v, in CPU.iter_unpack(memoryview(data)[size(n):size(n, 1)])] if cpu else None
        detail = dispatch(rows, stream["live"]["rate"], bounds)
        check(detail["late"] <= sum(w["late"] for w in trace["windows"]), "excess dispatch delay")
        if cpu:
            detail["worker_cpu"] = trace["worker_cpu"]
        result.append(dict(trial=trial["trial"], **detail))
    check(result, "need matched live traces")
    return result


def table(trials):
    lines = ["| Trial | GETs | Late dispatch | After preparation | Gap ≥250 µs | Off CPU ≥250 µs | Wait ms | Gap ms | Off CPU ms |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for t in trials:
        missed = f'{t["inactive"]:,}' if "inactive" in t else "—"
        off = f'{t["off"]/1e6:.3f}' if "off" in t else "—"
        lines.append(f'| {t["trial"]} | {t["gets"]:,} | {t["late"]:,} | {t["after"]:,} | {t["gap"]:,} | '
                     f'{missed} | {t["wait"]/1e6:.3f} | {t["wall"]/1e6:.3f} | {off} |')
    lines.extend(["", "| Trial | Other socket ≥250 µs | GET attempts ms | SET attempts ms |",
                  "|---|---:|---:|---:|"])
    for t in trials:
        lines.append(f'| {t["trial"]} | {t["other"]:,} | {t["get_ns"]/1e6:.3f} | {t["set_ns"]/1e6:.3f} |')
    return lines


def trial_table(folder, order):
    rows = ["| Trial | Recorded | Durable SETs | IDs checked | GET p99 ms | Late GETs | Missed seconds |",
            "|---|---|---:|---:|---:|---:|---:|"]
    for t in compare(folder, order):
        name = t["trial"]
        r = json.loads((folder/name/"verified.json").read_text())["recovered"]
        recorded = "yes" if "worker_cpu" in t.get("capture", {}) else "no"
        rows.append(f'| {name} | {recorded} | {t["sets"]:,} | {r["checked"]:,} | '
                    f'{t["p99_ms"]:.3f} | {t["late"]:,} | {t["missed"]} |')
    return rows


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order")
    cli.add_argument("--json", action="store_true")
    args = cli.parse_args()
    trials = report(args.folder, args.order)
    if args.json:
        print(json.dumps(trials, indent=2))
    else:
        print("\n".join([*trial_table(args.folder, args.order), "", *table(trials)]))
