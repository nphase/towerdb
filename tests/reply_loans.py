# SPDX-License-Identifier: BUSL-1.1
"""Real sockets and 50 ms delayed SPDK reads on the disposable owners-loans target."""
import socket
import struct
import sys
import time

from network import encode, reply
from reactor_group import info, shard
from spdk_group import connect, refused, serve

keys = [[bytes(range(255)) + bytes([i]) for i in range(256)
         if shard(bytes(range(255)) + bytes([i])) == owner][:3] for owner in range(2)]
values = [[bytes([owner, j]) * 4096 for j in range(2)] for owner in range(2)]


def wait_for(client, field, pred):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        if pred(client.info()[field]):
            return
        time.sleep(.001)
    raise AssertionError(field)


refused(1, b"requires multiple SPDK reactors", "--reuse-replies")
assert sys.argv[1:] in ([], ["--early-replies"])
early = bool(sys.argv[1:])
with serve(2, "--initialize", "--reuse-replies", "--rotate-accept", "--adaptive-wake",
           *sys.argv[1:]) as (_, client):
    assert client.info()["early_replies"] == early
    for group, pair in zip(keys, values):
        for k, v in zip(group, pair):
            assert client.set(k, v)
    c = connect()
    remote = 1 - info(c)[b"reactor_owner"]
    a, b, missing = keys[remote]
    va, vb = values[remote]
    prefix = f"reactor_{remote}_"
    assert c("GET", a) == va
    before = client.info()[prefix+"reply_loans"]
    assert c("GET", b) == vb
    assert client.info()[prefix+"reply_loans"] == before + 1
    assert c("GET", missing) is None
    assert c("HELLO", 3)[b"proto"] == b":3"
    assert c("GET", missing) == b"_"
    packet = encode("GET", a)
    c.socket.sendall(packet[:-3])
    c.socket.sendall(packet[-3:] + encode("PING") + encode("GET", b) +
                     encode("MGET", a, b, a) + encode("GET", a))
    assert [reply(c.stream) for _ in range(5)] == [va, b"+PONG", vb, [va, vb, va], va]
    # Close after admission while the target is holding a delayed read.
    before = client.info()[prefix+"reply_loans"]
    c.socket.sendall(encode("GET", b))
    wait_for(client, prefix+"reply_loans", lambda n: n == before + 1)
    # A loan is counted when posted. The destination increments inflight
    # only when it takes the request. Require both before disconnecting.
    wait_for(client, prefix+"inflight", lambda n: n > 0)
    c.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    c.close()
    fresh = connect()
    assert fresh("PING") == b"+PONG"
    wait_for(client, prefix+"inflight", lambda n: n == 0)
    assert fresh("GET", a) == va and fresh("GET", missing) is None
    if early:
        local = info(fresh)[b"reactor_owner"]
        assert fresh("GET", keys[local][0]) == values[local][0]
        assert client.info()[f"reactor_{local}_early_local"] > 0
    fresh.close()

with serve(2) as (_, client):
    assert not client.info()["reuse_replies"] and not client.info()["early_replies"]
    for group, pair in zip(keys, values):
        assert client.mget(group) == [*pair, None]
print("verified forwarded GET buffer ownership, pipeline, disconnect and restart")
