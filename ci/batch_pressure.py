# SPDX-License-Identifier: BUSL-1.1
"""Send six-key atomic overwrites without pausing for cleanup, alone and with a reader."""
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import json
from pathlib import Path
import tempfile
from threading import Event
from time import monotonic_ns

from redis.exceptions import ResponseError

from trim_runtime import COUNT, ROUNDS, check, key, run, value


def exercise(client, pace, *, concurrent):
    versions = [0]*COUNT
    refused = 0
    started, stop = Event(), Event()

    def reader():
        samples = []
        values = {value(0, v) for v in range(ROUNDS+1)}
        while not stop.is_set():
            t = monotonic_ns()
            got = client.get(key(0))
            samples.append(monotonic_ns()-t)
            check(got in values, "reader observed a torn value")
            started.set()
        return sorted(samples)

    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(reader) if concurrent else None
        try:
            check(not concurrent or started.wait(12), "reader did not start")
            before = monotonic_ns()
            for version in range(1, ROUNDS+1):
                with client.pipeline(transaction=False) as p:
                    for i in range(0, COUNT, 6):
                        p.mset({key(k): value(k, version) for k in range(i, i+6)})
                    replies = p.execute(raise_on_error=False)
                check(len(replies) == COUNT//6, "lost batch reply")
                for j, ack in enumerate(replies):
                    if isinstance(ack, ResponseError):
                        check(str(ack) == "OOM storage capacity reached", str(ack))
                        refused += 1
                    else:
                        check(ack is True, "missing ACK")
                        versions[6*j:6*j+6] = [version]*6
            elapsed = monotonic_ns()-before
        finally:
            stop.set()
        samples = result.result() if result else []
    n = len(samples)
    return versions, dict(pace=pace, refused=refused, ns=elapsed, gets=n,
                          p99_ns=samples[n-1-n//100] if n else 0,
                          max_ns=samples[-1] if n else 0, versions=versions[::6])


if __name__ == "__main__":
    for pct, concurrent in ((95, False), (75, False), (95, True), (75, True)):
        for runtime in (False, True):
            for pace in ([True, False] if runtime else [False, True]):
                with tempfile.TemporaryDirectory() as name:
                    trial = partial(exercise, concurrent=concurrent)
                    row = run(Path(name), runtime, False, pressure=trial, pace=pace, pct=pct)
                    print(json.dumps(row, sort_keys=True), flush=True)
