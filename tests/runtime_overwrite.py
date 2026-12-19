# SPDX-License-Identifier: BUSL-1.1
"""Compare cross-runtime cold and warm overwrites with a delayed read and no value cache."""
import os
from pathlib import Path
import secrets
import signal
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from runtime_trial import serve

env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
key, value = bytes(range(256)), bytes(range(256))*32
base = ["--cache-mib", "0", "--ring", "--async-probes", "--work-budgets", "--ttl-probes"]


def kill(proc):
    proc.kill()
    assert proc.wait(10) == -signal.SIGKILL


with serve("seastar", env, True, base, killed=True) as (proc, admin):
    assert admin.set(key, value)
    kill(proc)

for arm, enabled in enumerate((0, 1, 1, 0)):
    for engine in ("native", "seastar"):
        flags = [*base, "--overwrite-cache-mib", str(enabled)]
        with serve(engine, env, False, flags, killed=True) as (proc, admin):
            assert admin.get(key) == value
            before = admin.info()
            assert before.get("overwrite_cache_mib", 0) == enabled and not before.get("overwrite_hits")
            assert before["cache_mib"] == 0 and not before["probe_reads"] and before["async_gets"] == 1
            for i in range(4):
                value = bytes([arm, i, len(engine), 0]) * 2048
                begin = time.monotonic_ns()
                assert admin.set(key, value, px=60000 if i == 2 else None)
                ack = time.monotonic_ns()
                assert admin.get(key) == value
                end = time.monotonic_ns()
                m = admin.info()
                hits = m.get("overwrite_hits", 0)
                assert hits == enabled * i and m["probe_reads"] == i + 1 - hits
                assert m["async_gets"] == i+2 and m["async_commits"] == i+1
                assert m["ttl_probe_reads"] == (i >= 2 and not enabled)
                print("OVERWRITE", arm, engine, i, enabled, hits, m["probe_reads"],
                      ack-begin, end-ack, flush=True)
            kill(proc)

with serve("native", env, False, base) as (_, admin):
    assert not admin.info().get("overwrite_cache_mib") and admin.get(key) == value
print("Nine cold reopens after process loss passed", flush=True)
