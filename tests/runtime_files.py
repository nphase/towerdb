# SPDX-License-Identifier: BUSL-1.1
"""Single-shard socket, timer, crash and admission checks in the Linux test image."""
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from network import Client, encode, reply, serve


def fields(client):
    return {k: int(v) for line in client("INFO").splitlines()
            for k, _, v in [line.partition(b":")] if v.isdigit()}


with tempfile.TemporaryDirectory() as d:
    name = d + "/store"
    for extra in ([], ["--reactor", "--shards", "2"], ["--reactor", "--profile-get"],
                  ["--reactor", "--poll-us", "5"]):
        p = subprocess.run([sys.argv[1], "--file", name, *extra], timeout=10, capture_output=True)
        assert p.returncode != 0 and not os.listdir(d)
    with serve(name, mode="periodic", flush_ms=15, reactor=True) as (port, proc):
        key, value = bytes(range(256)), bytes(range(256)) * 32
        c = Client(port)
        assert fields(c)[b"seastar"] == 1
        data = encode("SET", key, value) + encode("GET", key)
        for pos in range(0, len(data), 13):
            c.socket.sendall(data[pos:pos+13])
        c.socket.shutdown(socket.SHUT_WR)
        assert reply(c.stream) == b"+OK" and reply(c.stream) == value
        assert c.stream.read() == b""
        c.close()
        # No foreground command can force this periodic commit.
        time.sleep(.25)
        proc.kill()
        assert proc.wait(10) == -signal.SIGKILL
    with serve(name, reactor=True) as (port, proc):
        c = Client(port)
        assert c("GET", key) == value
        assert c("SET", "expiry", "discard", "PX", 100) == b"+OK"
        time.sleep(.4)
        assert fields(c)[b"keys"] == 1
        assert c("GET", "expiry") is None
        bad = Client(port)
        bad.socket.sendall(b"*1\r\n$99999999\r\n")
        assert reply(bad.stream).startswith(b"-ERR") and bad.stream.read() == b""
        bad.close()
        assert c("HELLO", 3)[b"proto"] == b":3"
        assert c("GET", "absent") == b"_"
        # Fill a peer's output path, keep serving, then reset it mid-response.
        slow = Client(port)
        slow.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        slow.socket.sendall(encode("MGET", *[key] * 64) * 32)
        assert slow.stream.read(1) == b"*"
        assert c("GET", key) == value
        slow.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        slow.close()
        assert c("PING") == b"+PONG"
        assert c("TOWER.CHECKPOINT") == b"+QUEUED"
        time.sleep(.3)
        assert fields(c)[b"checkpoints"] >= 1
        peers = []
        try:
            until = time.monotonic() + 5
            while fields(c)[b"connected_clients"] != 1:
                assert time.monotonic() < until
                time.sleep(.01)
            for _ in range(511):
                peer = Client(port)
                peers.append(peer)
                assert peer("PING") == b"+PONG"
            assert fields(c)[b"connected_clients"] == 512
            with socket.create_connection(("127.0.0.1", port), timeout=3) as extra:
                try:
                    extra.sendall(encode("PING"))
                    assert extra.recv(1) == b""
                except ConnectionResetError:
                    pass
            assert c("GET", key) == value
            proc.terminate()
            assert proc.wait(10) == 0
        finally:
            for peer in peers:
                peer.close()
            c.close()
print("Seastar framing, half-close, periodic kill, TTL, slow peer, checkpoint and connection bound passed")
