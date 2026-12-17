# SPDX-License-Identifier: BUSL-1.1
"""Two minutes of guest scheduling measurements without TowerDB or storage I/O."""
import argparse
from concurrent.futures import ProcessPoolExecutor
import json
import os
from pathlib import Path
import time

from durable_report import check

CPUS = (0, 1, 2, 4, 6, 8, 10, 11)
MINUTE = 60 * 10**9
THRESHOLD = 10_000_000


def probe(cpu, origin):
    os.sched_setaffinity(0, {cpu})
    clock = time.monotonic_ns
    check(clock() < origin, "missed probe startup")
    while clock() < origin:
        time.sleep(.0005)
    results = []
    previous = clock()
    for minute in (1, 2):
        peak = count = slow = 0
        deadline = origin + minute * MINUTE
        while previous < deadline:
            if cpu == 0:
                time.sleep(.002)
            now = clock()
            delta = now - previous
            if delta > peak:
                peak = delta
                start = previous - origin
                phase = (time.time_ns() - delta) % MINUTE
            count += 1
            if delta >= THRESHOLD:
                slow += 1
            previous = now
        results.append(dict(cpu=cpu, minute=minute, samples=count, stalls=slow,
                            peak_ns=peak, offset_ns=start, phase_ns=phase))
    return results


def report(rows):
    check([(r["cpu"], r["minute"]) for r in rows] ==
          [(cpu, m) for cpu in CPUS for m in (1, 2)], "incomplete control")
    print("| Guest CPU | Minute | Samples | Gaps ≥10 ms | Largest gap ms | Clock second |")
    print("|---|---:|---:|---:|---:|---:|")
    for r in rows:
        stop = r["minute"] * MINUTE
        check(0 <= r["phase_ns"] < MINUTE and stop-MINUTE <= r["offset_ns"] < stop and
              0 <= r["stalls"] <= r["samples"] and r["samples"] > 0 and
              0 < r["peak_ns"] < MINUTE and bool(r["stalls"]) == (r["peak_ns"] >= THRESHOLD),
              "bad control interval")
        print(f"| {r['cpu']} | {r['minute']} | {r['samples']:,} | {r['stalls']:,} | "
              f"{r['peak_ns']/1e6:.2f} | {r['phase_ns']/1e9:.3f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("path", type=Path)
    cli.add_argument("--run", action="store_true")
    args = cli.parse_args()
    if args.run:
        check(set(CPUS) <= os.sched_getaffinity(0), "unavailable guest CPUs")
        with args.path.open("x") as f, ProcessPoolExecutor(max_workers=len(CPUS)) as pool:
            origin = time.monotonic_ns() + 2_000_000_000
            runs = [pool.submit(probe, cpu, origin) for cpu in CPUS]
            rows = [r for run in runs for r in run.result(timeout=150)]
            report(rows)
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
    else:
        report(list(map(json.loads, args.path.read_text().splitlines())))
