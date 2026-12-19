# SPDX-License-Identifier: BUSL-1.1
"""Test a predicted local delay using just four pinned clocks and the independent host echo."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from durable_report import check
from host_probe import record

SECOND = 1_000_000_000
LIMIT = 250_000


def worker(cpu, begin, end, folder):
    os.sched_setaffinity(0, {cpu})
    clock = time.monotonic_ns
    check(clock() < begin, "worker missed start")
    gaps = []
    left = begin-clock()
    if left > 10_000_000:
        time.sleep((left-10_000_000)/SECOND)
    while clock() < begin:
        pass
    start = prev = clock()
    count = 0
    while prev < end:
        now = clock()
        if now-prev >= LIMIT:
            gaps.append([prev, now])
        prev = now
        count += 1
    with (folder/f"cpu-{cpu}.json").open("x") as f:
        json.dump(dict(cpu=cpu, first=start, last=prev, samples=count, gaps=gaps), f)


def guest(folder, begin, end, silent=False):
    remaining = begin-time.monotonic_ns()
    check(0 < remaining < 300*SECOND, "requested guest time must be in the next five minutes")
    children = [subprocess.Popen([sys.executable, "-B", __file__, folder, "--at", str(begin),
                                  "--worker", str(cpu)], stdin=subprocess.DEVNULL,
                                 stdout=sys.stderr) for cpu in (2, 4, 6, 8)]
    try:
        if silent:
            check(all(p.wait(330) == 0 for p in children), "clock worker failed")
            return
        os.sched_setaffinity(0, {3})
        print("ready", flush=True)
        while os.read(0, 1) == b"?":
            at = time.monotonic_ns()
            if at > end+SECOND:
                print("done", flush=True)
                break
            print(at, flush=True)
        check(all(p.wait(5) == 0 for p in children), "clock worker failed")
    finally:
        for p in children:
            if p.poll() is None:
                p.kill()
            p.wait()


def host(folder, begin, silent=False):
    folder.mkdir(mode=0o700)
    repo = Path(__file__).resolve().parents[1]
    command = ["docker", "run", "--rm", "-i", "--network", "none",
               "-v", f"{repo}:/src:ro", "-v", f"{folder.resolve()}:/out",
               "towerdb-allocator", "python3", "-B", "/src/ci/phase_clock.py",
               "/out", "--guest", "--at", str(begin)]
    if silent:
        subprocess.run([*command, "--silent"], check=True, stdin=subprocess.DEVNULL)
        return
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        result = record(proc)
    with (folder/"host.json").open("x") as f:
        json.dump(result, f, separators=(",", ":"))
    print("host samples", len(result["samples"]))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("--at", type=int, required=True, help="start in Linux CLOCK_MONOTONIC ns")
    cli.add_argument("--silent", action="store_true", help="omit the host echo")
    modes = cli.add_mutually_exclusive_group()
    modes.add_argument("--guest", action="store_true")
    modes.add_argument("--worker", type=int, choices=(2, 4, 6, 8))
    args = cli.parse_args()
    end = args.at+20*SECOND
    if args.worker:
        worker(args.worker, args.at, end, args.folder)
    elif args.guest:
        guest(args.folder, args.at, end, args.silent)
    else:
        host(args.folder, args.at, args.silent)
