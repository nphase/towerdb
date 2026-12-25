# SPDX-License-Identifier: BUSL-1.1
"""Remote owner reads, disconnects, pipelined RESP3 and post-kill recovery."""
from contextlib import closing, ExitStack
from itertools import combinations
from pathlib import Path
import select
import signal
import socket
import struct
import tempfile
import time

from network import encode, reply
from reactor_group import info, shard
from spdk_group import connect, pending, serve
from tls import certificates

options = ["--rotate-accept", "--adaptive-wake", "--work-budgets", "--reuse-replies",
           "--ring", "--async-reclaim", "--async-probes", "--resume-gets", "queued",
           "--cache-mib", "0", "--async-mget"]
with serve(2, "--initialize", *options) as (proc, admin), ExitStack() as stack:
    peers = [stack.enter_context(closing(connect())) for _ in range(5)]
    origins = {peer: info(peer)[b"reactor_owner"] for peer in peers}
    batch, observer, other = next((a, b, c) for a, b, c in combinations(peers, 3)
                                  if origins[a] == origins[b] == origins[c])
    remote = 1 - origins[batch]
    prefix = f"reactor_{remote}_".encode()
    choices = [bytes(range(255)) + bytes([i]) for i in range(256)]
    local = next(k for k in choices if shard(k) != remote)
    missing, *keys = [k for k in choices if shard(k) == remote][:19]
    values = [bytes([j, 0]) * 4096 for j in range(len(keys))]
    for k, v in zip(keys, values):
        assert admin.set(k, v)
    assert batch("MGET", local, keys[0]).startswith(b"-CROSSSLOT")
    assert batch("TOWER.MGETPTTL", local, keys[0]).startswith(b"-CROSSSLOT")
    assert batch("HELLO", 3)[b"proto"] == b":3"
    packet = encode("MGET", *keys, missing, keys[0])
    batch.socket.sendall(packet[:-1])
    batch.socket.sendall(packet[-1:] + encode("PING"))
    pending(observer, remote)
    assert observer("GET", missing) is None
    # This GET needs its own 50 ms target read. It must finish while the
    # multi-window response is still private to the remote reactor.
    start = time.monotonic_ns()
    assert observer("GET", keys[-1]) == values[-1]
    elapsed = time.monotonic_ns() - start
    assert elapsed >= 45_000_000 and not select.select([batch.socket], [], [], 0)[0]
    assert reply(batch.stream) == [*values, b"_", values[0]]
    assert reply(batch.stream) == b"+PONG"
    meta = info(observer)
    assert meta[prefix+b"mgets"] == 1 and meta[prefix+b"gets_during_mget"] == 2
    print("COLD_GET", elapsed, flush=True)
    assert meta[prefix+b"mget_reads"] == 18 and meta[prefix+b"mget_shared"] == 1
    paired = encode("TOWER.MGETPTTL", *keys[:5], missing, keys[0])
    batch.socket.sendall(paired + encode("PING"))
    pending(observer, remote)
    assert observer("GET", missing) is None
    assert reply(batch.stream) == [part for v in values[:5] for part in (v, b":-1")] + [
        b"_", b":-2", values[0], b":-1"]
    assert reply(batch.stream) == b"+PONG"
    assert info(observer)[prefix+b"mget_paired"] == 1
    for peer, request in ((batch, packet), (other, paired)):
        peer.socket.sendall(request)
        pending(observer, remote)
        peer.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        peer.close()
        deadline = time.monotonic() + 5
        while info(observer)[prefix+b"inflight"]:
            assert time.monotonic() < deadline
    assert info(observer)[prefix+b"mget_paired"] == 2
    assert info(observer)[prefix+b"mgets"] == 4
    values[-1] = b"acknowledged"
    assert observer("SET", keys[-1], values[-1]) == b"+OK"
    proc.kill()
    assert proc.wait(10) == -signal.SIGKILL
with serve(2, "--ring") as (_, client):
    assert not client.info()["async_mget"]
    assert client.mget([*keys, missing]) == [*values, None]
with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    certificates(root)
    with serve(2, *options, mtls=("127.0.0.1", root)) as (_, client):
        # A maximum-size RESP2 array crosses many TLS records. Keep an
        # empty response and an ordered follower on the same connection.
        group = (keys[:-1] * 8)[:127]
        expected = (values[:-1] * 8)[:127]
        pipe = client.pipeline(transaction=False)
        pipe.mget(group).mget([missing, keys[-1]]).ping()
        assert pipe.execute() == [expected, [None, b"acknowledged"], True]
        assert client.info()[prefix.decode()+"mgets"] == 2
        pipe.execute_command("TOWER.MGETPTTL", *keys[:7]).ping()
        assert pipe.execute() == [[part for v in values[:7] for part in (v, -1)], True]
        assert client.info()[prefix.decode()+"mget_paired"] == 1
print("Remote MGET, RESP3 pipeline, disconnect, SIGKILL, 19 states and mTLS pipeline verified",
      flush=True)
