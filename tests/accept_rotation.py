# SPDX-License-Identifier: BUSL-1.1
"""Rotate the listener under churn, forwarding, saturation and restart."""
from concurrent.futures import ThreadPoolExecutor
import os
import resource
import socket
import sys
import tempfile
import time

from network import Client, encode, reply, serve
from reactor_group import shard, info


def connect(port):
    c = Client(port)
    assert c("AUTH", "guard") == b"+OK"
    return c


def wait_count(c, count):
    deadline = time.monotonic() + 5
    while info(c)[b"connected_clients"] != count:
        assert time.monotonic() < deadline
        time.sleep(.005)


def exercise(path, adaptive=False):
    keys = [next(bytes([j]) * 256 for j in range(256) if shard(bytes([j]) * 256) == i)
            for i in range(2)]
    with serve(path, shards=2, reactor=True, rotate=True, password="guard", adaptive=adaptive) as (port, p):
        admin = connect(port)
        assert info(admin)[b"reactor_owner"] == 0 and info(admin)[b"rotate_accept"] == 1
        for seq in range(1, 16):
            c = connect(port)
            assert info(c)[b"reactor_owner"] == seq % 2
            c.close()

        def run(_):
            c = connect(port)
            try:
                owner = info(c)[b"reactor_owner"]
                c.socket.sendall((encode("INCR", keys[1 - owner]) + encode("INCR", keys[owner])) * 2)
                c.socket.shutdown(socket.SHUT_WR)
                results = [int(reply(c.stream)[1:]) for i in range(4)]
                return owner, results
            finally:
                c.close()

        with ThreadPoolExecutor(12) as pool:
            rows = list(pool.map(run, range(64)))
        assert sum(o for o, _ in rows) == 32
        for i in range(2):
            outcomes = [number for owner, results in rows for k, number in enumerate(results)
                        if (owner if k % 2 else 1 - owner) == i]
            assert sorted(outcomes) == list(range(1, 129))
        wait_count(admin, 1)
        stats = info(admin)
        assert stats[b"reactor_0_accepted"] == stats[b"reactor_1_accepted"] == 40
        assert stats[b"reactor_forwarded"] == 128 and not stats[b"rejected_commands"]
        # The 513th successful TCP handshake is refused at admission. It
        # must still pass the listener on so later connections can succeed.
        limit = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
        if limit == resource.RLIM_INFINITY or limit >= 600:
            peers = [connect(port) for _ in range(511)]
            wait_count(admin, 512)
            with socket.create_connection(("127.0.0.1", port), timeout=5) as rejected:
                try:
                    assert rejected.recv(1) == b""
                except ConnectionResetError:
                    pass
            peers.pop().close()
            wait_count(admin, 511)
            replacement = connect(port)
            assert info(replacement)[b"reactor_owner"] == 0
            assert replacement("PING") == b"+PONG"
            replacement.close()
            for peer in peers:
                peer.close()
            wait_count(admin, 1)
            print("512 admitted, next refused, listener advanced")
        admin.close()
        p.kill()
        p.wait()
    with serve(path, shards=2, reactor=True) as (port, _):
        c = Client(port)
        assert info(c)[b"rotate_accept"] == 0
        assert [c("GET", k) for k in keys] == [b"128", b"128"]
        c.close()


if __name__ == "__main__":
    if hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
        sys.exit(77)
    with tempfile.TemporaryDirectory() as d:
        exercise(d + "/store")
        exercise(d + "/adaptive", adaptive=True)
