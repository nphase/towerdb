# SPDX-License-Identifier: BUSL-1.1
"""Observe an isolated Linux timing trial from the machine running Docker."""
import argparse
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time

from durable_report import check


def guest(name, cache):
    # The workload keeps the placement of maintenance_trial. Only the
    # echo process uses an otherwise unassigned logical CPU.
    os.environ["PATH"] = "/opt/spdk/scripts:" + os.environ["PATH"]
    if cache is None:
        cmd = [sys.executable, "-B", "/src/ci/phase_trial.py", name]
    else:
        cmd = [sys.executable, "-B", "/src/ci/maintenance_trial.py", name,
               "--cache", str(cache), "--sockets", "tls", "--worker-gaps"]
    echo(cmd)


def echo(cmd):
    with subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=sys.stderr) as child:
        os.sched_setaffinity(0, {3})
        print("ready", flush=True)
        while os.read(0, 1) == b"?":
            at = time.monotonic_ns()
            if child.poll() is not None:
                print("done", flush=True)
                break
            print(at, flush=True)
        check(child.wait(timeout=600) == 0, "guest workload failed")


def record(proc):
    check(proc.stdout.readline() == b"ready\n", "probe did not start")
    samples, ticks = [], []
    while True:
        before = time.monotonic_ns()
        proc.stdin.write(b"?")
        proc.stdin.flush()
        while not select.select([proc.stdout], [], [], .001)[0]:
            tick = time.monotonic_ns()
            check(tick-before < 30_000_000_000, "guest echo timed out")
            ticks.append(tick)
        line = proc.stdout.readline()
        after = time.monotonic_ns()
        if line == b"done\n":
            break
        check(line.strip().isdigit(), "missing guest sample")
        samples.append((before, int(line), after))
        time.sleep(.001)
    check(proc.wait(timeout=30) == 0, "probe failed")
    return dict(samples=samples, ticks=ticks)


def host(build, name, cache, image):
    required = ("phase_probe", "address_probe") if cache is None else ("towerd_scratch", "latency_scratch")
    check(all((build/tool).is_file() for tool in required), "expected the Linux scratch build directory")
    source = Path(__file__).resolve().parents[1]
    command = ["docker", "run", "--rm", "-i", "--network", "none",
               "--tmpfs", "/tmp:rw,size=2g,mode=1777",
               "-v", f"{source}:/src:ro", "-v", f"{build}:/out", "-w", "/out",
               "-e", "LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib",
               image, "python3", "-B", "/src/ci/host_probe.py", name,
               "--guest", *(["--phase"] if cache is None else ["--cache", str(cache)])]
    folder = build/name
    check(not folder.exists(), "use a fresh trial directory")
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        result = record(proc)
    with (folder/"host.json").open("x") as f:
        json.dump(result, f, separators=(",", ":"))
    print(name, len(result["samples"]), "host exchanges")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("name")
    fixture = cli.add_mutually_exclusive_group(required=True)
    fixture.add_argument("--cache", choices=(2, 5), type=int)
    fixture.add_argument("--phase", action="store_true")
    cli.add_argument("--image", default="towerdb-allocator")
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--build", type=Path)
    mode.add_argument("--guest", action="store_true")
    args = cli.parse_args()
    check(Path(args.name).name == args.name and args.name not in ("", ".."), "invalid folder name")
    if args.guest:
        guest(args.name, args.cache)
    else:
        host(args.build.resolve(), args.name, args.cache, args.image)
