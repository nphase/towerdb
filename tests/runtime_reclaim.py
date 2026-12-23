# SPDX-License-Identifier: BUSL-1.1
"""Overlap one old-value read with a real SPDK cleaner publication, then change runtimes."""
import os
from pathlib import Path
import secrets
import signal
import sys
import time

from network import Client, encode, reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import serve


def run(engine, enabled):
    env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
    key = bytes(range(256))
    keys = [b"a", b"b", b"c", b"d", b"unrelated", key]
    values = [bytes([i]) * 8192 for i in range(len(keys))]
    update = key * 32
    flags = ["--ring", "--cache-mib", "0", "--work-budgets", "--async-reclaim",
             "--coalesce-reclaim", "--async-probes"]
    with serve(engine, env, True, [*flags, *(["--reclaim-probes"] if enabled else [])],
               killed=True) as (proc, admin):
        # Six three-page extents. The first four are relocated, the SET
        # target is outside the source window and absent from the cache.
        assert admin.mset(dict(zip(keys, values)))
        writer = Client(6380)
        assert writer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
        info = admin.info()
        assert info["reclaim_probes"] == enabled and not info["probe_reads"]
        assert admin.execute_command("TOWER.CHECKPOINT") == b"QUEUED"
        # INFO itself queues behind a ring publication. Send directly
        # into the 45 ms source-read window and check the counters later.
        packet = encode("SET", key, update) + encode("GET", key)
        start = time.monotonic_ns()
        writer.socket.sendall(packet)
        assert reply(writer.stream) == b"+OK"
        ack = time.monotonic_ns()
        assert reply(writer.stream) == update
        read = time.monotonic_ns()
        values[-1] = update
        info = admin.info()
        assert info["probe_reads"] == 1 and info["ring_async_commits"] >= 1
        assert info.get("reclaim_probe_reads", 0) == enabled
        assert info.get("reclaim_probe_ready", 0) == enabled
        assert not info["rejected_commands"]
        proc.kill()
        assert proc.wait(10) == -signal.SIGKILL
        writer.close()

    other = "native" if engine == "seastar" else "seastar"
    with serve(other, env, False, flags) as (_, client):
        assert client.dbsize() == len(keys) and client.mget(keys) == values
    print("RECLAIM_PROBE", engine, enabled, ack - start, read - start, flush=True)


if __name__ == "__main__":
    run(sys.argv[1], int(sys.argv[2]))
