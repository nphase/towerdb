# SPDX-License-Identifier: BUSL-1.1
"""Kill one SPDK owner during asynchronous checkpointing, reopen on the other runtime."""
import os
from pathlib import Path
import secrets
import signal
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import serve


def key(i):
    return i.to_bytes(4, "little") + bytes(range(252))


def value(i, version):
    return i.to_bytes(4, "little") + version.to_bytes(4, "little") + bytes(range(256)) * 31 + bytes(248)


def verify(client):
    assert client.dbsize() == sum(v is not None for v in expected)
    for start in range(0, len(expected), 32):
        assert client.mget([key(i) for i in range(start, start + 32)]) == expected[start:start + 32]


def wait_for(client, ready):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        fields = client.info()
        if ready(fields):
            return fields
        time.sleep(.001)
    raise RuntimeError("expected checkpoint progress")


def pending(client, previous):
    def active(info):
        assert info["checkpoints"] == previous, "copy finished before interruption"
        return info["checkpoint_read_pending"] > 0
    return wait_for(client, active)


def exercise(engine, first):
    options = ["--async-checkpoint", "--reserve-checkpoint"]
    if probes:
        options += ["--async-probes", "--cache-mib", "0"]
    if appends:
        options.append("--async-appends")
    if deferred:
        options.append("--defer-mirrors")
    if skip:
        options.append("--skip-empty")
    killed = False
    try:
        with serve(engine, env, first, options) as (proc, client):
            if first:
                for i, data in enumerate(expected):
                    assert client.set(key(i), data)
            verify(client)
            for cycle in range(3):
                assert client.execute_command("TOWER.CHECKPOINT") == b"QUEUED"
                pending(client, cycle)
                for j in range(24):
                    i = (j * 37 + cycle * 3 + (0 if first else 11)) % len(expected)
                    if j % 3 == 0:
                        assert client.delete(key(i)) == int(expected[i] is not None)
                        expected[i] = None
                    else:
                        expected[i] = value(i, cycle + (1 if first else 4))
                        assert client.set(key(i), expected[i])
                assert client.execute_command("TOWER.CHECKPOINT") == b"QUEUED"
                info = pending(client, cycle)
                assert info["checkpoint_reads"] > 0 and 1 <= info["checkpoint_read_peak"] <= 8
                assert info["async_appends"] == int(appends)
                if cycle and appends:
                    assert 0 < info["append_batches"] <= info["append_extents"]
                    assert 1 <= info["append_peak"] <= 9
                assert info["async_probes"] == int(probes)
                assert bool(info["probe_reads"]) == probes
                assert info["defer_mirrors"] == int(deferred)
                assert info["skip_empty"] == int(skip)
                assert bool(info["checkpoint_skipped_slots"]) == skip
                if cycle == 2:
                    assert bool(info["checkpoint_deferred_records"]) == deferred
                    proc.kill()
                    assert proc.wait(10) == -signal.SIGKILL
                    killed = True
                    break
                wait_for(client, lambda s: s["checkpoints"] == cycle + 1)
                verify(client)
    except RuntimeError as err:
        # process() reports even an intentional SIGKILL as an abnormal exit.
        if not killed or str(err) != f"taskset exited with {-signal.SIGKILL}":
            raise
    assert killed
    print(engine, "two switches and 72 acknowledged changes before kill", flush=True)


appends = "--async-appends" in sys.argv[1:]
probes = "--async-probes" in sys.argv[1:]
deferred = "--defer-mirrors" in sys.argv[1:]
skip = "--skip-empty" in sys.argv[1:]
env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
expected = [value(i, 0) for i in range(1024)]
exercise("native", True)
exercise("seastar", False)
with serve("native", env, False) as (_, client):
    verify(client)
print("Both cross-runtime reopens and 7168 key checks passed")
