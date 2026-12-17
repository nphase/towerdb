# SPDX-License-Identifier: BUSL-1.1
"""Terminate native workers and reactors during traffic, then check every prior ACK."""
import os
import signal
import subprocess
import sys
import tempfile

from network import Client, encode, serve
from reactor_group import shard

# Exercise teardown before the listener or workers exist. A startup error
# must release the signal waiter even if the new thread has not run yet.
for _ in range(4):
    result = subprocess.run([sys.argv[1], "--invalid-option"], capture_output=True, timeout=5)
    assert result.returncode == 1 and b"missing option value" in result.stderr

# A background shell may ignore SIGINT. The server should still receive it.
signal.signal(signal.SIGINT, signal.SIG_IGN)
group = not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) >= 2
layouts = [(False, 1), (True, 1)] + ([(True, 2)] if group else [])
for reactor, count in layouts:
    with tempfile.TemporaryDirectory() as d:
        keys = [next(bytes([j]) * 256 for j in range(256)
                     if shard(bytes([j]) * 256, count) == i) for i in range(count)]
        versions = [None] * count
        for turn, mode in enumerate(("durable", "periodic", "buffered") * 2):
            with serve(d + "/db", mode=mode, reactor=reactor, shards=count,
                       flush_ms=60000, adaptive=count > 1) as (port, p):
                client = Client(port)
                try:
                    for i, key in enumerate(keys):
                        assert client("GET", key) == versions[i]
                        versions[i] = bytes([turn * 2 + i]) * 8192
                        assert client("SET", key, versions[i]) == b"+OK"
                    # Keep incoming traffic and unread replies at shutdown.
                    client.socket.sendall(b"".join(encode("GET", key) for key in keys) * 32)
                    if turn in (1, 2, 5):
                        client.close()
                    p.send_signal(signal.SIGTERM if turn % 2 else signal.SIGINT)
                    assert p.wait(8) == 0, (reactor, count, turn, p.returncode)
                finally:
                    client.close()
        with serve(d + "/db", reactor=reactor, shards=count) as (port, _):
            client = Client(port)
            assert [client("GET", key) for key in keys] == versions
            client.close()

print(f"{len(layouts) * 6} native shutdown and reopen cycles passed")
