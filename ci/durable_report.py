# SPDX-License-Identifier: BUSL-1.1
"""Validate the ten durable trials and print a Markdown comparison."""
import argparse
from pathlib import Path
import re

ORDER = ["previous", "default", "overlap", "prefill", "both"]
COUNTERS = {"rejected_commands", "keys", "cache_mib", "pages_read", "pages_written",
            "commit_generations", "checkpoints"}
HELPER = {"overlap_reads", "gets_during_commit", "commit_queue_stops"}
WORKLOAD = "keys=4096 value_bytes=8192 clients=4 rate=3000 seconds=12"


def check(ok, message):
    if not ok:
        raise ValueError(message)


def parse(text):
    cases, lines = {}, []
    active = None
    for line in text.splitlines():
        if line.startswith("CASE "):
            _, name, n = line.split()
            active = (name, int(n))
            check(active not in cases, "duplicate case")
            cases[active] = {}
        if active is None:
            continue
        row = cases[active]
        if line == WORKLOAD:
            row["workload"] = True
        elif re.fullmatch("startup_ms=[0-9]+", line):
            row["startup_ms"] = int(line.split("=")[1])
        elif re.fullmatch(r"(GET|SET)( [a-z0-9_]+=[0-9]+){8}", line):
            op, *fields = line.split()
            check(op not in row, "duplicate latency row")
            row[op] = {key: int(value) for key, value in (x.split("=") for x in fields)}
        elif re.fullmatch("[a-z_]+:[0-9]+", line):
            k, val = line.split(":")
            if k not in COUNTERS | HELPER:
                continue
            check(k not in row, "duplicate counter")
            row[k] = int(val)
        elif not line.startswith("CASE "):
            continue
        lines.append(line)
    expected = [(k, 1) for k in ORDER] + [(k, 2) for k in reversed(ORDER)]
    check(list(cases) == expected, "missing or out-of-order cases")
    for (name, n), row in cases.items():
        required = COUNTERS | {"startup_ms", "workload", "GET", "SET"}
        check(required <= row.keys(), f"missing fields in {name} {n}")
        check(row["workload"] and row["keys"] == 4096, "wrong workload")
        check(row["GET"]["samples"] == 30630 and row["SET"]["samples"] == 5370,
              "wrong sample counts")
        check(row["cache_mib"] == row["checkpoints"] == row["rejected_commands"] == 0,
              "cache, checkpoint or rejected operation")
        check(row["pages_read"] == 108008, "unexpected backend read count")
        check(row["pages_written"] == 3 * (4096 + 5370) + row["commit_generations"],
              "unexpected data or publication write count")
        if name != "previous":
            enabled = name in ("overlap", "both")
            check(HELPER <= row.keys() and row["overlap_reads"] == int(enabled), "helper state")
            check(row["gets_during_commit"] <= row["GET"]["samples"], "bad GET count")
            if not enabled:
                check(row["gets_during_commit"] == row["commit_queue_stops"] == 0, "inactive helper")
    return cases, lines


def report(cases):
    print("| Server | GET P99 (µs) | SET P99 (µs) | GETs during commit | Startup (ms) |")
    print("|---|---:|---:|---:|---:|")
    for name in ORDER:
        rows = [cases[name, n] for n in (1, 2)]
        values = [" / ".join(f'{r[op]["p99_ns"] / 1000:,.1f}' for r in rows) for op in ("GET", "SET")]
        values.extend(" / ".join(f"{r.get(key, 0):,}" for r in rows)
                      for key in ("gets_during_commit", "startup_ms"))
        print("| " + " | ".join([name.capitalize(), *values]) + " |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--save", type=Path, help="write only the verified benchmark records")
    args = parser.parse_args()
    cases, records = parse(args.log.read_text())
    report(cases)
    if args.save:
        with args.save.open("x") as output:
            output.write("\n".join(records) + "\n")
