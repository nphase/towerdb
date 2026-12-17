# SPDX-License-Identifier: BUSL-1.1
"""Disconnect four writers during a delayed publication and immediately stop the owners."""
from contextlib import ExitStack, closing
from itertools import permutations
import json
from pathlib import Path
import select
import subprocess
import sys
import time

from contention import contend
from durable_report import check

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from spdk_group import connect, encode, info, serve, shard


def written():
    # Probe the lower RAM bdev. An INFO request would itself queue behind
    # the local publication when all four owners are busy.
    result = json.loads(subprocess.check_output(
        ["rpc.py", "bdev_get_iostat", "-b", "scratch"], timeout=3))
    stats, = result["bdevs"]
    check(stats["name"] == "scratch", "wrong backing device")
    return stats["bytes_written"]


def run(output):
    variant = output.name.split("-")[1]
    n = 4
    keys = [[bytes([i])*256 for i in range(256) if shard(bytes([i])*256, n) == owner][:2]
            for owner in range(n)]
    values = [[bytes([i*2+j])*8192 for j in range(2)] for i in range(n)]
    with contend(output, variant, serve, n, "--initialize", "--async-checkpoint",
                 "--defer-mirrors", "--work-budgets", "--group-sets", "8",
                 "--async-probes", "--async-appends"):
        with ExitStack() as stack:
            writers = [stack.enter_context(closing(connect())) for _ in range(n)]
            origins = [info(c)[b"reactor_owner"] for c in writers]
            # Maximize forwarding without assuming which owner accepted a socket.
            def cross(order):
                return sum(origins[j] != i for i, j in enumerate(order))

            order = max(permutations(range(n)), key=cross)
            check(cross(order) >= n-1, "too few remote writers")
            before = written()
            start = time.monotonic_ns()
            for i, j in enumerate(order):
                a, b = keys[i]
                writers[j].socket.sendall(encode("MSET", a, values[i][0], b, values[i][1]))
            # Each MSET starts with one three-page write. No owner can
            # submit its second extent until the first 300 ms delay ends.
            while written() - before < n*3*4096:
                check(time.monotonic_ns()-start < 300_000_000, "first writes were not observed")
            check(not select.select([c.socket for c in writers], [], [], 0)[0], "early reply")
            # Closing the writer sockets is followed directly by SIGTERM.
        elapsed = time.monotonic_ns()-start
        check(elapsed < 300_000_000, f"missed the first completion window at {elapsed} ns")
    with serve(n) as (_, client):
        check(client.dbsize() == 2*n, "recovery key count")
        for group, pair in zip(keys, values):
            check(client.mget(group) == pair, "incomplete publication after disconnect")
    shutdown = json.loads((output / "shutdown").read_text())
    print(f"DRAIN {variant} pending={n} remote={cross(order)} disconnect_ns={elapsed} replies=0 "
          f"exit={shutdown['exit']} shutdown_ns={shutdown['shutdown_ns']} verified={2*n}", flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
