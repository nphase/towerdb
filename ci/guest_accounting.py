# SPDX-License-Identifier: BUSL-1.1
"""Compare monotonic gaps, guest thread CPU and voluntary/involuntary switches."""
import argparse
from concurrent.futures import ProcessPoolExecutor
import json
import os
from pathlib import Path
import resource
import time

from durable_report import check

NS = 10**9
CPUS = (2, 4, 6, 8)
LIMIT = 2_000_000
SPAN = 6*NS
CONTROL = 30_000_000


def snap():
    left = time.monotonic_ns()
    cpu = time.thread_time_ns()
    r = resource.getrusage(resource.RUSAGE_THREAD)
    right = time.monotonic_ns()
    return left, cpu, r.ru_nvcsw, r.ru_nivcsw, right


def control(sleep):
    a = snap()
    if sleep:
        time.sleep(CONTROL/NS)
    else:
        while time.thread_time_ns()-a[1] < CONTROL:
            pass
    return [a, snap()]


def worker(cpu, center):
    os.sched_setaffinity(0, {cpu})
    wait = center-SPAN-time.monotonic_ns()
    check(wait > NS, "missed worker start")
    time.sleep(wait/NS-.5)
    sleep, spin = control(True), control(False)
    start, stop = center-SPAN, center+SPAN
    check(time.monotonic_ns() < start, "late calibration")
    while time.monotonic_ns() < start:
        pass
    gaps = []
    first = prior = snap()
    previous = snap()
    count = 2
    while previous[4] < stop:
        current = snap()
        count += 1
        if current[4]-previous[4] >= LIMIT:
            # The prior CPU and switch readings precede the gap. The
            # extra snapshot follows it, even if a syscall itself stalled.
            # Do not skip that next interval in the outer loop.
            gaps.append((prior, previous, current, snap()))
        prior, previous = previous, current
    return dict(cpu=cpu, first=first, last=previous, count=count,
                sleep=sleep, spin=spin, gaps=gaps)


def throttle():
    folder = Path("/sys/fs/cgroup")
    counters = dict(line.split() for line in (folder/"cpu.stat").read_text().splitlines())
    return [(folder/"cpu.max").read_text().strip(),
            int(counters["nr_throttled"]), int(counters["throttled_usec"])]


def record(base, count):
    check(set(CPUS) <= os.sched_getaffinity(0) and 1 <= count <= 5, "invalid experiment")
    with ProcessPoolExecutor(max_workers=len(CPUS)) as pool:
        now = time.monotonic_ns()
        center = now+10*NS+(base-now-10*NS) % (60*NS)
        for i in range(count):
            prior = throttle()
            runs = [pool.submit(worker, cpu, center) for cpu in CPUS]
            samples = [f.result(timeout=90) for f in runs]
            row = dict(base=base, center=center, before=prior, after=throttle(), workers=samples)
            print(json.dumps(row, separators=(",", ":")), flush=True)
            center += 60*NS


def span(a, b):
    # Bound CPU and switch samples inside one monotonically timed interval.
    for sample in (a, b):
        check(len(sample) == 5 and all(type(x) is int and x >= 0 for x in sample)
              and sample[0] <= sample[4], "bad accounting snapshot")
    check(a[4] <= b[0] and all(x <= y for x, y in zip(a, b)), "reversed accounting")
    return b[4]-a[0], b[1]-a[1], b[2]-a[2], b[3]-a[3]


def analyze(row):
    from phase_timing import overlap
    center = row["center"]
    check((center-row["base"]) % (60*NS) == 0, "prediction changed")
    check([w["cpu"] for w in row["workers"]] == list(CPUS), "invalid CPU placement")
    before, after = row["before"], row["after"]
    check(before[0] == after[0] and len(before) == len(after) == 3 and
          all(0 <= a <= b for a, b in zip(before[1:], after[1:])), "bad throttle counters")
    results = []
    for w in row["workers"]:
        first, last = w["first"], w["last"]
        span(first, last)
        check(center-SPAN <= first[0] < center and last[4] >= center+SPAN and
              len(w["gaps"]) <= w["count"]-2, "short run")
        sleep, busy = span(*w["sleep"]), span(*w["spin"])
        check(sleep[0] >= CONTROL and sleep[2] > 0 and busy[1] >= CONTROL and
              w["sleep"][1][4] <= w["spin"][0][0] and w["spin"][1][4] <= first[0],
              "bad calibration")
        gaps = []
        prev = first[4]
        for a, b, c, d in w["gaps"]:
            span(a, b)
            span(b, c)
            span(c, d)
            left, right = b[4], c[4]
            check(first[0] <= a[0] and prev <= left and right <= last[4] and
                  right-left >= LIMIT, "overlapping or short gap")
            gaps.append((left, right, *span(a, d)))
            prev = right
        results.append((sleep, busy, gaps))
    joint = overlap([[(a, b) for a, b, *_ in gaps] for _, _, gaps in results])
    return results, joint


def report(rows):
    for row in rows:
        workers, (start, end) = analyze(row)
        center = row["center"]
        print("center", center, "joint_ns", end-start, "throttled_us", row["after"][2]-row["before"][2])
        for cpu, (sleep, busy, gaps) in zip(CPUS, workers):
            peak = max(gaps, key=lambda g: g[1]-g[0], default=None)
            if peak:
                a, b, wall, charged, voluntary, involuntary = peak
                print(cpu, len(gaps), a-center, b-a, wall, charged, voluntary, involuntary)
            else:
                print(cpu, 0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--results", type=Path)
    mode.add_argument("--base", type=int, help="reference on guest monotonic clock in ns")
    parser.add_argument("--count", type=int, default=3)
    args = parser.parse_args()
    if args.results:
        report(list(map(json.loads, args.results.read_text().splitlines())))
    else:
        record(args.base, args.count)
