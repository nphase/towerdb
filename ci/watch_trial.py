# SPDX-License-Identifier: BUSL-1.1
"""Correlate loopback response stalls with external Linux CPU clock readings."""
import os
import subprocess
import time
from pathlib import Path


def watch(cmd, env, out, server, target):
    # The taskset commands for the server and client each supply their own
    # CPU mask. Keep this sampler on a separate guest CPU during measurement.
    affinity = os.sched_getaffinity(0)
    os.sched_setaffinity(0, {0})
    samples = []
    try:
        with subprocess.Popen(cmd, env=env, stdout=out) as proc:
            try:
                # Linux clock_getcpuclockid(pid) encodes the process ID and
                # CPUCLOCK_SCHED. Read all threads including pinned workers.
                clocks = [(~pid << 3) | 2 for pid in (target, server, proc.pid)]
                begin = time.monotonic_ns()
                while proc.poll() is None:
                    stamp = time.monotonic_ns()
                    if stamp - begin > 90_000_000_000:
                        raise subprocess.TimeoutExpired(cmd, 90)
                    try:
                        cpu = [time.clock_gettime_ns(clock) for clock in clocks]
                    except OSError:
                        if proc.poll() is None:
                            raise
                        break
                    samples.append((stamp, time.time_ns(), *cpu, time.monotonic_ns()))
                    time.sleep(.002)
            finally:
                if proc.poll() is None:
                    proc.kill()
    finally:
        os.sched_setaffinity(0, affinity)
    with Path(out.name).with_name("clocks").open("x") as f:
        for record in samples:
            print(*record, file=f)
    return proc
