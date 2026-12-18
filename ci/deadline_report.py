# SPDX-License-Identifier: BUSL-1.1
"""Compare the five-minute arrival schedules using their exact deadline counts."""
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"tools"))
from stream_check import DeadlineCounts
from durable_report import check

SUITES = {
    "stream": ("Proxy polling", "Proxy waiting"),
    "pulse": ("Observed waiting", "Observed polling"),
    "native": ("Native TLS", "Proxy control"),
    "multidrive": ("Four controllers",),
    "ownerwatch": ("Owner timing",),
    "targetwatch": ("Target timing",),
    "reportcpu": ("Separate reporter",),
}


def compare(row):
    p, w = row["plan"], row["windows"]
    check(p["seconds"] == len(w) == 300 and p["rate"] == 16000 and
          row["LOAD"]["completed"] == 4800000 and row["CAPACITY"]["refused"] == 0,
          "incomplete five-minute run")
    counts = DeadlineCounts()
    for window in w:
        check(window["gets"] == 13600 and window["sets"] == 2400 and not window["refused"],
              "unexpected arrivals")
        counts.add(window)
    stats = counts.summary(row["GET"])
    check(stats["late"] == sum(row["GET_LATE"][key] for key in
                               ("both", "dispatch_only", "rtt_only", "combined")),
          "deadline totals")
    return stats


def report():
    print("| Run | GET p99 µs | Late GETs | Exact p99 met | Missed seconds | Longest streak (s) | "
          "First start (s) | Most late GETs in a second |")
    print("|---|---:|---:|---|---:|---:|---:|---:|")
    for suite, labels in SUITES.items():
        name = f"docker-cycle-{suite}.jsonl"
        rows = (ROOT/"docs"/"results"/name).read_text().splitlines()
        check(len(rows) == len(labels), "unexpected comparison size")
        for label, line in zip(labels, rows):
            row = json.loads(line)
            d = compare(row)
            print(f'| [{label}](results/{name}) | {row["GET"]["p99_ns"]/1000:,.3f} | '
                  f'{d["late"]:,} | {"Yes" if d["meets_get_p99"] else "No"} | {d["missed_seconds"]} | '
                  f'{d["longest_miss_seconds"]} | {d["first_longest_start"] or "—"} | '
                  f'{d["most_late_gets"]:,} |')


if __name__ == "__main__":
    report()
