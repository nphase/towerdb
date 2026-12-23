# SPDX-License-Identifier: BUSL-1.1
"""Real sockets and 50 ms delayed SPDK reads on the disposable owners-loans target."""
import os
from pathlib import Path
import signal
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
pid, options = int(sys.argv[1]), sys.argv[2:]
assert pid > 1 and Path(f"/proc/{pid}/exe").resolve().name == "nvmf_tgt"
status = Path(f"/proc/{pid}/status")
assert f"PPid:\t{os.getppid()}" in status.read_text().splitlines()
modes = ("control", "scan", "collect", "send")
mode = None
if options[:1] == ["--trace-reply-pass"]:
    mode = options[1]
    assert mode in modes and options[2:] in ([], ["--reply-slots"])
else:
    assert set(options) <= {"--early-replies", "--reply-slots"}
early = mode == "send" or "--early-replies" in options
with serve(2, "--initialize", "--reuse-replies", "--rotate-accept", "--adaptive-wake",
           *options) as (_, client):
    assert client.info()["early_replies"] == early
    if mode:
        assert client.info()["trace_reply_pass"] == modes.index(mode)+1
    assert client.info()["reply_slots"] == ("--reply-slots" in options)
    for group, pair in zip(keys, values):
        for k, v in zip(group, pair):
            assert client.set(k, v)
    # Observe on the socket owner. Maintenance on the storage owner can
    # synchronously drain pending reads and stall its own INFO commands.
    origin = client.info()["reactor_owner"]
    c = connect()
    if info(c)[b"reactor_owner"] != origin:
        c.close()
        c = connect()
    assert info(c)[b"reactor_owner"] == origin
    wait_for(client, "connected_clients", lambda n: n == 2)
    remote = 1 - origin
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
    # The 50 ms delay alone can elapse between two INFO observations.
    # Hold this fixture's target until the old socket has been dropped
    # and the socket owner can still respond without storage.
    try:
        os.kill(pid, signal.SIGSTOP)
        deadline = time.monotonic() + 2
        while "T (stopped)" not in status.read_text():
            assert time.monotonic() < deadline
            time.sleep(.001)
        c.socket.sendall(encode("GET", b))
        wait_for(client, prefix+"reply_loans", lambda n: n == before + 1)
        wait_for(client, prefix+"inflight", lambda n: n == 1)
        if mode and mode != "control":
            # Observe a real readiness check against the stopped read before
            # destroying the client that owns its completion.
            field = f"reactor_{origin}_reply_checks"
            checks = client.info()[field]
            wait_for(client, field, lambda n: n > checks)
        c.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        c.close()
        wait_for(client, "connected_clients", lambda n: n == 1)
        assert client.ping() and client.info()[prefix+"inflight"] == 1
    finally:
        os.kill(pid, signal.SIGCONT)
    fresh = connect()
    assert fresh("PING") == b"+PONG"
    wait_for(client, prefix+"inflight", lambda n: n == 0)
    assert fresh("GET", a) == va and fresh("GET", missing) is None
    if early:
        local = info(fresh)[b"reactor_owner"]
        assert fresh("GET", keys[local][0]) == values[local][0]
        assert client.info()[f"reactor_{local}_early_local"] > 0
    if mode:
        metrics = client.info()
        for i in range(2):
            name = f"reactor_{i}_reply_"
            assert metrics[name+"failed"] == 0
            if not early:
                assert metrics[name+"sends"] == 0
            if mode == "control":
                assert metrics[name+"visits"] == 0
    fresh.close()

with serve(2) as (_, client):
    meta = client.info()
    assert "trace_reply_pass" not in meta
    assert not meta["reuse_replies"] and not meta["early_replies"] and not meta["reply_slots"]
    for group, pair in zip(keys, values):
        assert client.mget(group) == [*pair, None]
print("verified forwarded GET buffer ownership, pipeline, disconnect and restart", *options)
