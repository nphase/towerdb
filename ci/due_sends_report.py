# SPDX-License-Identifier: BUSL-1.1
"""Verify matched client sweep orders and measure both dispatch and reply progress."""
import argparse
import json
from pathlib import Path

from capture_paths import SSD_FLOOR
from client_placement import PRIORITY
from durable_report import check
import live_pair
from live_capture import NS, percentile
from read_interval_report import compare
from stream_check import TARGET_NS, verify


class Progress:
    def __init__(self, rate):
        self.rate = rate
        self.ready = []
        self.replies = [[], []]
        self.gaps = [0, 0]
        self.long = self.inherited = self.reads = self.blocked = 0

    def observe(self, r, server, parts):
        # The longest gap between visits might be a partial write retry.
        # Only count gaps wholly after the final request write.
        check(r.sent <= r.written <= r.finish and
              (r.away_end <= r.written or r.away_start >= r.written),
              "visit gap straddles request completion")
        self.replies[r.get].append(r.finish-r.written)
        self.gaps[r.get] += r.away_start >= r.written and r.away_end-r.away_start >= TARGET_NS
        if r.get:
            due = r.slot * NS // self.rate
            available = max(due, r.previous, r.prepared)
            check(r.sent >= available, "early send")
            self.ready.append(r.sent-available)
            self.blocked += r.previous-due >= TARGET_NS
            self.long += r.finish-due >= SSD_FLOOR
            self.inherited += r.previous-due >= SSD_FLOOR
            self.reads += parts["data"] >= SSD_FLOOR

    def totals(self):
        sets, gets = self.replies
        check(len(gets) == len(self.ready) and max(self.inherited, self.reads) <= self.long,
              "inconsistent GET progress")
        return dict(gets=len(gets), sets=len(sets), ready=sum(d >= TARGET_NS for d in self.ready),
                    ready_ns=percentile(self.ready), blocked=self.blocked,
                    get_ns=percentile(gets), set_ns=percentile(sets),
                    get_gaps=self.gaps[1], set_gaps=self.gaps[0],
                    long=self.long, inherited=self.inherited, reads=self.reads)


def report(folder, order):
    check(order in PRIORITY, "expected round robin and priority sends")
    results = []
    for t in compare(folder, order):
        name = t["trial"]
        item = {key: t[key] for key in ("trial", "keys", "sets", "late", "missed", "p99_ms",
                                        "set_p99_ms", "dispatch_p99_ms", "rtt_p99_ms")}
        if "due_sends" in t:
            counts = t["due_sends"]
            item["moved"] = {k: counts[k+"0"] + counts[k+"1"] for k in ("turns", "doubles", "gets", "sets")}
        if "capture" in t:
            check("paired" in t, "need paired request traces")
            path = folder/name
            stream = verify(path/"stream.txt")
            progress = Progress(stream["live"]["rate"])
            check(live_pair.inspect(path, stream, progress.observe) == t["paired"], "changed paired trace")
            item["progress"] = progress.totals()
        results.append(item)
    return results


def table(results):
    lines = ["| Trial | Traced | GETs moved | SETs moved | GET p99 ms | Dispatch ms | Round trip ms | SET p99 ms | Late GETs | Missed seconds |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in results:
        traced = "yes" if "progress" in r else "no"
        moved = r.get("moved")
        counts = f'{moved["gets"]:,} | {moved["sets"]:,}' if moved else "— | —"
        lines.append(f'| {r["trial"]} | {traced} | {counts} | {r["p99_ms"]:.3f} | {r["dispatch_p99_ms"]:.3f} | '
                     f'{r["rtt_p99_ms"]:.3f} | {r["set_p99_ms"]:.3f} | {r["late"]:,} | {r["missed"]} |')
    if any("progress" in r for r in results):
        lines.extend(["", "| Trial | Prior reply | Ready GETs delayed | Ready p99 µs | GET reply p99 µs | SET reply p99 µs | GET gaps | SET gaps | Long GETs | Inherited | Storage |",
                      "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"])
        for r in results:
            if "progress" not in r:
                continue
            p = r["progress"]
            lines.append(f'| {r["trial"]} | {p["blocked"]:,} | {p["ready"]:,} | {p["ready_ns"]/1000:,.1f} | '
                         f'{p["get_ns"]/1000:,.1f} | {p["set_ns"]/1000:,.1f} | {p["get_gaps"]:,} | '
                         f'{p["set_gaps"]:,} | {p["long"]:,} | {p["inherited"]:,} | {p["reads"]:,} |')
    return lines


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", choices=PRIORITY)
    cli.add_argument("--json", action="store_true")
    args = cli.parse_args()
    results = report(args.folder, args.order)
    print(json.dumps(results, indent=2) if args.json else "\n".join(table(results)))
