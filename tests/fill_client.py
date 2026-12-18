# SPDX-License-Identifier: BUSL-1.1
"""Only an exact timed SET capacity reply can enter the refusal histogram."""
from concurrent.futures import ThreadPoolExecutor
import os
import socket
import subprocess
import sys
import tempfile
import time

from network import Client, reply, serve
from reactor_group import info, shard

tower, latency = sys.argv[1:]
oom = b"-OOM storage capacity reached\r\n"


def run(port, *options, status=0):
    p = subprocess.run([latency, *options, str(port), "1", "100", "1", "1", "8192"],
                       env=dict(os.environ, TOWER_PASSWORD="fill-test"),
                       capture_output=True, timeout=10, text=True)
    assert p.returncode == status, (p.returncode, p.stdout, p.stderr)
    if status in (0, 3):
        return {name: {k: int(v) for k, v in (part.split("=") for part in fields)}
                for name, *fields in map(str.split, p.stdout.splitlines())}
    assert "LOAD " not in p.stdout and "CAPACITY " not in p.stdout
    assert "fill-test" not in p.stderr and "xxxx" not in p.stderr and "OOM" not in p.stderr
    return p.stderr


def exercise(mode, status, *driver):
    payload = bytes(8) + b"x"*8184
    key = bytes(8) + bytes(range(248))
    if mode == "strict":
        key = b"bench:0"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(2)
        listener.settimeout(8)
        port = listener.getsockname()[1]

        def server():
            sock, _ = listener.accept()
            with sock, sock.makefile("rb") as stream:
                assert reply(stream) == [b"SET", key, payload]
                if mode == "preload":
                    sock.sendall(oom)
                    return
                sock.sendall(b"+OK\r\n")
            sock, _ = listener.accept()
            writes = 0
            with sock, sock.makefile("rb") as stream:
                sock.settimeout(5)
                for _ in range(100):
                    command = reply(stream)
                    if command[0] == b"GET":
                        assert command == [b"GET", key]
                        if mode == "get":
                            sock.sendall(oom)
                            return
                        sock.sendall(b"$8192\r\n" + payload + b"\r\n")
                        continue
                    assert command == [b"SET", key, payload]
                    writes += 1
                    if mode == "get":
                        sock.sendall(b"+OK\r\n")
                    elif mode == "closed":
                        return
                    elif mode == "timeout":
                        # Withhold the reply until the client's five-second
                        # receive timeout. It must not retry the mutation.
                        sock.settimeout(8)
                        assert sock.recv(1) == b""
                        return
                    elif mode == "split":
                        sock.sendall(b"-")
                        time.sleep(.001)
                        sock.sendall(oom[1:])
                    else:
                        sock.sendall({"strict": oom, "partial": oom[:-1],
                                      "wrong": b"-OOM different error\r\n",
                                      "busy": b"-BUSY shard queue full\r\n",
                                      "mixed": b"+O" + oom}[mode])
                        return
                return writes

        with ThreadPoolExecutor(1) as pool:
            result = pool.submit(server)
            logs = run(port, *([] if mode == "strict" else ["--capacity"]), *driver, status=status)
            count = result.result(timeout=10)
        if status == 1 and mode != "preload":
            assert "lane=1 seq=" in logs and (" GET " if mode == "get" else " SET ") in logs
            reason = {"partial": "connection closed before complete reply",
                      "closed": "connection closed before complete reply",
                      "timeout": "TCP receive timeout"}.get(mode, "unexpected reply bytes")
            assert reason in logs, logs
            if mode == "timeout" and driver:
                timing = {k: int(v) for k, v in (part.split("=") for part in logs.split() if "=" in part)}
                assert 0 < timing["max_poll_gap_ns"] <= timing["no_progress_ns"]
                assert timing["no_progress_ns"] >= 5_000_000_000
                assert timing["unsent_bytes"] == 0 and timing["expected_bytes_left"] == 5
        if mode == "split":
            assert 0 < count < 100
            assert logs["CAPACITY"]["offered"] == 100
            assert logs["CAPACITY"]["refused"] == logs["REFUSED"]["samples"] == count
            assert logs["LOAD"]["completed"] == logs["GET"]["samples"] == 100 - count
            assert not logs["SET"]["samples"] and logs["REFUSED"]["p99_ns"] > 0


for mode in ("preload", "get", "strict", "closed", "partial", "timeout", "wrong", "busy", "mixed"):
    exercise(mode, 1)
exercise("split", 3)
for mode in ("get", "strict", "closed", "partial", "wrong", "busy", "mixed", "timeout"):
    exercise(mode, 1, "--poll-workers", "1")
exercise("split", 3, "--poll-workers", "1")
with tempfile.TemporaryDirectory() as root:
    with serve(root + "/db", reactor=True, password="fill-test") as (port, _):
        for bad in ("0", "51", "-1", "25x"):
            invalid = subprocess.run([tower, "--file", root + "/invalid", "--checkpoint-step-pct", bad],
                                     capture_output=True, timeout=5)
            assert invalid.returncode and b"invalid numeric option" in invalid.stderr
        for args in (("--trace-client", "--capacity"), ("--probe", "get", "--capacity")):
            run(port, *args, status=2)
        data = run(port, "--capacity", "--auth")
        assert data["LOAD"]["completed"] == 100 and not data["CAPACITY"]["refused"]
        assert data["SET"]["samples"] > 0 and not data["REFUSED"]["samples"]
        peer = Client(port)
        assert peer("AUTH", "fill-test") == b"+OK"
        assert info(peer)[b"checkpoint_step_pct"] == 50
        assert peer("GET", bytes(8) + bytes(range(248))) == bytes(8) + b"x"*8184
        peer.close()

    for reactor, width in ((False, 1), (False, 2), (True, 1), (True, 2)):
        if width == 2 and hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
            continue
        path = root + f"/refuse-{reactor}-{width}"
        with serve(path, reactor=reactor, shards=width, rotate=reactor and width > 1,
                   keys=1, step=10) as (port, _):
            peer = Client(port)
            assert not info(peer)[b"storage_refusals"]
            assert info(peer)[b"checkpoint_step_pct"] == 10
            for owner in range(width):
                keys = [bytes([j]) for j in range(256) if shard(bytes([j]), width) == owner]
                assert peer("SET", keys[0], b"first") == b"+OK"
                for k in keys[1:owner+2]:
                    assert peer("SET", k, b"blocked") == oom[:-2]
                assert peer("SET", keys[0], b"second") == b"+OK"
                assert peer("GET", keys[0]) == b"second" and peer("GET", keys[1]) is None
            meta = info(peer)
            assert meta[b"storage_refusals"] == meta[b"key_limit_refusals"] == width * (width + 1) // 2
            assert meta[b"rejected_commands"] == 0
            if reactor and width == 2:
                assert meta[b"reactor_0_storage_refusals"] == 1
                assert meta[b"reactor_1_storage_refusals"] == 2
                assert meta[b"reactor_0_key_limit_refusals"] == 1
                assert meta[b"reactor_1_key_limit_refusals"] == 2
            assert peer("MSET", keys[0], b"x", keys[1], b"y") == oom[:-2]
            assert peer("GET", keys[0]) == b"second"
            assert info(peer)[b"key_limit_refusals"] == meta[b"key_limit_refusals"] + 1
            peer.close()
        with serve(path, reactor=reactor, shards=width, keys=1) as (port, _):
            peer = Client(port)
            assert not info(peer)[b"storage_refusals"] and not info(peer)[b"key_limit_refusals"]
            peer.close()
