# SPDX-License-Identifier: BUSL-1.1
"""Hold an older read open, then stall the new SET at the head of the queue."""
from contextlib import closing, ExitStack
import select
import signal
import sys
import time

from network import encode, reply
from reactor_group import info, shard
from spdk_group import connect, serve


def run(n, policy):
    base = ["--cache-mib", "0", "--work-budgets", "--ring", "--async-reclaim", "--async-probes"]
    if n > 1:
        base += ["--rotate-accept", "--adaptive-wake"]
    stable = bytes(range(256))*32
    keys = [bytes(range(255)) + bytes([i]) for i in range(256)]
    keys = [k for k in keys if shard(k, n) == 0]
    expected = {keys[0]: stable}
    for i, (seastar, enabled) in enumerate(((False, False), (False, True), (n == 1, True), (n == 1, False))):
        mode = policy if enabled else "queued"
        setup = [] if i else ["--initialize"]
        with serve(n, *setup, *base, "--resume-gets", mode, seastar=seastar,
                   startup=40) as (proc, admin), ExitStack() as stack:
            if not i:
                assert admin.set(keys[0], stable)
            assert admin.mget(list(expected)) == list(expected.values())
            meta = admin.info()
            assert meta["independent_gets"] == enabled and meta["queued_commit_gets"]
            prefix = "reactor_0_" if n > 1 else ""
            assert (prefix+"ring_independent_gets" in meta) == enabled
            assert meta["maintenance_gets"] == (mode == "maintenance")
            assert (prefix+"ring_maintenance_gets" in meta) == (mode == "maintenance")
            clients = [stack.enter_context(closing(connect())) for _ in range(4*n+1)]
            if n > 1:
                clients = [c for c in clients if info(c)[b"reactor_owner"] == 1]
            block, writer, dependent, safe = clients[:4]
            key = keys[i+1]
            value = bytes([i, 0])*4096
            # One request per connection. The initial storage read gives
            # the other three sockets time to queue in a known order.
            block.socket.sendall(encode("GET", keys[0]))
            time.sleep(.020)
            writer.socket.sendall(encode("SET", key, value) + encode("GET", key))
            time.sleep(.015)
            dependent.socket.sendall(encode("GET", key))
            time.sleep(.015)
            assert not select.select([block.socket], [], [], 0)[0]
            sent = time.monotonic_ns()
            safe.socket.sendall(encode("GET", keys[0]) + encode("PING"))
            assert reply(block.stream) == stable
            assert reply(safe.stream) == stable
            elapsed = time.monotonic_ns()-sent
            if enabled:
                assert not select.select([writer.socket, dependent.socket], [], [], 0)[0], elapsed
            else:
                assert elapsed >= 450_000_000, "control did not wait for both writes"
            # PING is a separate queued command on this connection. The
            # control must not count its wait as part of the GET.
            assert reply(safe.stream) == b"+PONG"
            assert reply(writer.stream) == b"+OK" and reply(writer.stream) == value
            assert reply(dependent.stream) == value
            expected[key] = value
            meta = admin.info()
            if enabled:
                assert meta[prefix+"ring_independent_gets"] == 1
                # The owner may see the trailing PING before the commit ends.
                assert 1 <= meta[prefix+"ring_independent_checks"] <= 2
            if n > 1:
                assert meta["reactor_forwarded"] >= 5
            print("ORDER", n, "seastar" if seastar else "native", mode, elapsed,
                  meta.get(prefix+"ring_independent_checks", 0), flush=True)
            proc.kill()
            assert proc.wait(10) == -signal.SIGKILL
    with serve(n, "--ring", startup=40) as (_, client):
        assert client.mget(list(expected)) == list(expected.values())
        assert not client.info()["independent_gets"]
    print("RECOVERED", n, len(expected), flush=True)


run(int(sys.argv[1]), sys.argv[2] if len(sys.argv) > 2 else "independent")
