# SPDX-License-Identifier: BUSL-1.1
"""A verification server may read full images and age TTLs without publishing."""
from contextlib import closing
import hashlib
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from network import Reopened, encode, free_port, reply, serve
from reactor_group import shard

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from recovery_reads import execute_reads, read_only_id


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted unprotected recovery")


class Pipe:
    def __init__(self, record):
        self.record = record
        self.queued = False

    def config_get(self, key):
        assert key == "tower-recovery-id"
        self.queued = True

    def execute(self):
        assert self.queued
        return [b"value", -1, self.record]


def digest(folder):
    return {path.name: hashlib.sha256(path.read_bytes()).digest() for path in folder.iterdir()}


def run(folder, owners, reactor, ring):
    folder.mkdir()
    base = str(folder/"store")
    options = dict(shards=owners, reactor=reactor, ring=ring, word=ring, password="local",
                   shard_checkpoints=ring and owners > 1, pages=256)
    keys = [next(bytes([n])*256 for n in range(256) if shard(bytes([n])*256, owners) == owner)
            for owner in range(owners)]
    value = bytes(range(256))*32
    with serve(base, **options, start_pct=95 if ring else None) as (port, proc), \
            closing(Reopened(port)) as c:
        assert c("AUTH", "local") == b"+OK"
        reject(read_only_id, c.info())
        assert c("CONFIG", "GET", "tower-recovery-id") == []
        # Keep a live latest record and many obsolete pages above the
        # ordinary reopening threshold. Cleaning would change this image.
        for key in keys:
            for _ in range(67 if ring else 1):
                assert c("SET", key, value) == b"+OK"
        assert c("SET", "temporary", "v", "PX", "300") == b"+OK"
        until = time.monotonic() + .35
        proc.kill()
        assert proc.wait(10) == -signal.SIGKILL
    original = digest(folder)
    assert len(original) == owners
    markers = set()
    for _ in range(2):
        with serve(base, **options, read_only=True) as (port, _), closing(Reopened(port)) as c:
            assert c("SET", keys[0], "x").startswith(b"-NOAUTH")
            assert c("AUTH", "local") == b"+OK"
            initial = c.info()
            marker = read_only_id(initial)
            assert marker not in markers
            for old in markers:
                reject(read_only_id, initial, old)
            markers.add(marker)
            assert c("CONFIG", "GET", "tower-recovery-id") == [b"tower-recovery-id", marker.encode()]
            for bad in (dict(initial, pages_written=1), dict(initial, recovery_id=marker+"0"),
                        dict(initial, read_only=0), dict(initial, durability="periodic")):
                reject(read_only_id, bad)
            assert execute_reads(Pipe({"tower-recovery-id": marker}), marker) == [b"value", -1]
            reject(execute_reads, Pipe({}), marker)
            reject(execute_reads, Pipe({"tower-recovery-id": marker+"0"}), marker)
            assert c("PING") == b"+PONG" and c("SELECT", 0) == b"+OK"
            for k in keys:
                commands = [("sEt", k, b"x"), ("MSET", k, b"x"), ("MSETNX", k, b"x"),
                            ("DEL", k), ("UNLINK", k), ("GETDEL", k), ("PERSIST", k),
                            ("INCR", k), ("DECR", k), ("INCRBY", k, 2), ("DECRBY", k, 2),
                            ("EXPIRE", k, 1), ("PEXPIRE", k, 1), ("TOWER.COMMIT",),
                            ("TOWER.CHECKPOINT",), ("TOWER.CHECKPOINT", k), ("FUTURE", k)]
                c.socket.sendall(b"".join(encode(*a) for a in [("GET", k), *commands, ("GET", k)]))
                assert reply(c.stream) == value
                for command in commands:
                    assert reply(c.stream).startswith(b"-READONLY "), command[0]
                assert reply(c.stream) == value
                assert c("EXISTS", k) == b":1" and c("TTL", k) == b":-1"
                assert c("MGET", k) == [value] and c("TOWER.MGETPTTL", k) == [value, b":-1"]
            time.sleep(max(.05, until-time.monotonic()))
            assert c("GET", "temporary") is None and c("PTTL", "temporary") == b":-2"
            deadline = time.monotonic()+5
            while c.dbsize() != owners:
                assert time.monotonic() < deadline
                time.sleep(.02)
            end = c.info()
            read_only_id(end, marker)
            assert int(end["checkpoints"]) == 0 and int(end["rejected_commands"]) >= len(commands)*owners
            assert c("HELLO", 3)[b"proto"] == b":3"
            assert c("SET", keys[0], "x").startswith(b"-READONLY ")
            assert c("GET", keys[0]) == value
        assert digest(folder) == original
    with serve(base, **options) as (port, _), closing(Reopened(port)) as c:
        assert c("AUTH", "local") == b"+OK"
        assert c("GET", keys[0]) == value and c("SET", keys[0], "ok") == b"+OK"


with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    for args in ([], ["--reactor"], ["--initialize"], ["--prefill"], ["--durability", "buffered"],
                 ["--durability", "periodic"], ["--shards", "2"]):
        p = subprocess.run([sys.argv[1], "--port", str(free_port()), "--file", root/"missing",
                            "--read-only", *args], capture_output=True, timeout=10)
        assert p.returncode and not list(root.iterdir()) and b"ready" not in p.stdout
    run(root/"worker", 1, False, False)
    run(root/"banks", 1, True, False)
    run(root/"ring", 1, True, True)
    if sys.platform != "linux" or len(os.sched_getaffinity(0)) >= 2:
        run(root/"owners", 2, True, True)
