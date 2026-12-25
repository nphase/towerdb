# SPDX-License-Identifier: BUSL-1.1
"""Exercise the actual TCP server. Supply the executable as argv[1]."""
import concurrent.futures
import contextlib
import os
import socket
import subprocess
import sys
import tempfile
import time


def encode(*args):
    fields = [x if isinstance(x, bytes) else str(x).encode() for x in args]
    return b"*%d\r\n" % len(fields) + b"".join(
        b"$%d\r\n" % len(s) + s + b"\r\n" for s in fields)


def reply(f):
    line = f.readline()
    assert line.endswith(b"\r\n"), line
    body = line[1:-2]
    if line.startswith(b"$"):
        if body == b"-1":
            return None
        data = f.read(int(body))
        assert f.read(2) == b"\r\n"
        return data
    if line.startswith(b"*"):
        return [reply(f) for _ in range(int(body))]
    if line.startswith(b"%"):
        return {reply(f): reply(f) for _ in range(int(body))}
    return line[:-2]


class Client:
    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.stream = self.socket.makefile("rb")

    def __call__(self, *args):
        self.socket.sendall(encode(*args))
        return reply(self.stream)

    def close(self):
        self.stream.close()
        self.socket.close()


class Reopened(Client):
    """Small socket adapter for recovery tests without redis-py."""
    def dbsize(self):
        count = self("DBSIZE")
        assert count.startswith(b":")
        return int(count[1:])

    def info(self):
        return dict(line.split(":", 1) for line in self("INFO").decode().splitlines() if ":" in line)

    @contextlib.contextmanager
    def pipeline(self, *, transaction):
        assert not transaction
        self.commands = []
        yield self
        assert not self.commands

    def get(self, key):
        self.commands.append(("GET", key))

    def pttl(self, key):
        self.commands.append(("PTTL", key))

    def config_get(self, key):
        self.commands.append(("CONFIG", "GET", key))

    def execute(self):
        commands, self.commands = self.commands, []
        self.socket.sendall(b"".join(encode(*args) for args in commands))
        values = []
        for verb, *_ in commands:
            data = reply(self.stream)
            if verb == "PTTL":
                assert data.startswith(b":")
                data = int(data[1:])
            if verb == "CONFIG":
                assert len(data) == 2
                data = {data[0]: data[1]}
            values.append(data)
        return values


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def serve(path, shards=1, mode="durable", password="", flush_ms=None, direct=False, cache_mib=None, overlap=False, prefill=False,
          profile=False, poll_us=None, reactor=False, reserve=False, rotate=False, keys=1024, step=None,
          ring=False, pages=4096, adaptive=False, expiry_budget=None, pack=False, watch_fd=None,
          ring_cache=False, executable=None, shard_checkpoints=False, reply_slots=False, dense=False, headroom=False,
          word=False, trim_prefix=False, read_only=False, start_pct=None):
    port = free_port()
    extra = [] if flush_ms is None else ["--flush-ms", str(flush_ms)]
    if cache_mib is not None:
        extra += ["--cache-mib", str(cache_mib)]
    if step is not None:
        extra += ["--checkpoint-step-pct", str(step)]
    if ring:
        extra.append("--ring")
    if read_only:
        extra.append("--read-only")
    if start_pct is not None:
        extra += ["--ring-start-pct", str(start_pct)]
    if dense:
        extra.append("--dense-index")
    if word:
        extra.append("--word-index")
    if headroom:
        extra.append("--reclaim-headroom")
    if trim_prefix:
        extra.append("--trim-prefix")
    if shard_checkpoints:
        extra.append("--allow-shard-checkpoints")
    if ring_cache:
        extra.append("--ring-cache")
    if pack:
        extra.append("--pack-reclaim")
    if expiry_budget is not None:
        extra += ["--expiry-budget", str(expiry_budget)]
    if reserve:
        extra.append("--reserve-checkpoint")
    if watch_fd is not None:
        extra += ["--owner-watch-fd", str(watch_fd)]
    if reactor:
        extra.append("--reactor")
    if reply_slots:
        extra.append("--reply-slots")
    if adaptive:
        extra.append("--adaptive-wake")
    if rotate:
        extra.append("--rotate-accept")
    if profile:
        extra.append("--profile-get")
    if poll_us is not None:
        extra += ["--poll-us", str(poll_us)]
    if prefill:
        extra.append("--prefill")
    if overlap:
        extra.append("--overlap-reads")
    if direct:
        extra.append("--direct")
    p = subprocess.Popen([executable or sys.argv[1], "--file", path, "--port", str(port),
                          "--shards", str(shards), "--keys", str(keys), "--pages", str(pages),
                          "--durability", mode, *extra], env=dict(os.environ, TOWER_PASSWORD=password),
                         stdout=subprocess.PIPE, pass_fds=() if watch_fd is None else (watch_fd,))
    try:
        assert b"ready" in p.stdout.readline()
        yield port, p
    finally:
        if p.poll() is None:
            p.terminate()
            assert p.wait(10) == 0, f"server shutdown status {p.returncode}"


def main():
    with tempfile.TemporaryDirectory() as d:
        path = d + "/store"
        with serve(path) as (port, p):
            c = Client(port)
            assert c("PING") == b"+PONG"
            assert c("CONFIG","GET","tower-durability")==[b"tower-durability",b"durable"]
            half=Client(port)
            half.socket.sendall(encode("SET","half","ok")+encode("GET","half"))
            half.socket.shutdown(socket.SHUT_WR)
            assert reply(half.stream)==b"+OK" and reply(half.stream)==b"ok"
            half.close()
            assert c("MSET","a","v","b","w","a","x") == b"+OK"
            assert c("MGET","a","b") == [b"x",b"w"]
            assert c("tower.mgetpttl", "a", "absent", "a") == [b"x", b":-1", None, b":-2", b"x", b":-1"]
            for bad in ([], ["a", "x"*257], ["a"]*8):
                assert c("TOWER.MGETPTTL", *bad).startswith(b"-ERR")
            assert c("MSETNX", "absent", "new", "b", "replace") == b":0"
            assert c("MGET", "absent", "b") == [None, b"w"]
            assert c("MSETNX", "a", "new", "k" * 257, "x").startswith(b"-ERR")
            assert c("MSETNX", "absent", "new", "missing-value").startswith(b"-ERR")
            assert c("DEL","a","a","b") == b":2"
            assert c("msetnx", "a", "v", "b", "w", "a", "x") == b":1"
            assert c("MGET", "a", "b") == [b"x", b"w"]
            assert c("DEL", "a", "b") == b":2"
            key, value = bytes(range(256)), b"a\r\n\x00"*2048
            request = encode("SET", key, value) + encode("GET", key)
            for i in range(0, len(request), 17):
                c.socket.sendall(request[i:i+17])
            assert reply(c.stream) == b"+OK" and reply(c.stream) == value
            assert c("SET", key, "x", "NX") is None
            assert c("SET", "missing", "x", "XX") is None
            assert c("SET", "t", "1", "PX", 10000) == b"+OK"
            assert c("INCR", "t") == b":2"
            assert int(c("PTTL", "t")[1:]) > 0
            a, ms, b, again = c("TOWER.MGETPTTL", "t", "t")
            assert a == b == b"2" and ms == again and 0 < int(ms[1:]) <= 10000
            assert c("PERSIST", "t") == b":1"
            assert c("MGET", "t", "absent") == [b"2", None]
            assert c("PEXPIRE", "t", "1") == b":1"
            time.sleep(.02)
            assert c("GET", "t") is None
            assert c("SET", "n", 2**63-1) == b"+OK"
            assert c("INCR", "n").startswith(b"-ERR")
            assert c("GETDEL", "n") == str(2**63-1).encode()
            assert c("HELLO", 3)[b"proto"] == b":3"
            assert c("TOWER.MGETPTTL", "t", key) == [b"_", b":-2", value, b":-1"]
            assert c("GET", "t") == b"_"
            assert c("TOWER.CHECKPOINT") == b"+QUEUED"
            assert c("SET", "after", "checkpoint") == b"+OK"
            c.close()
            p.kill()
            p.wait()
        with serve(path) as (port, _):
            c = Client(port)
            assert c("GET", key) == value
            assert c("GET", "after") == b"checkpoint"
            assert c("GET", "n") is None
            c.socket.sendall(b"*1\r\n$99999999\r\n")
            assert reply(c.stream).startswith(b"-ERR")
            c.close()
        with serve(d+"/parallel", 2, "periodic") as (port, _):
            def increment(i):
                s = Client(port)
                s.socket.sendall((encode("INCR", "counter")+encode("SET", i, i))*100)
                for _ in range(100):
                    assert reply(s.stream).startswith(b":")
                    assert reply(s.stream) == b"+OK"
                s.close()
            with concurrent.futures.ThreadPoolExecutor(6) as pool:
                list(pool.map(increment, range(6)))
            c = Reopened(port)
            assert c("GET", "counter") == b"600"
            info = c.info()
            assert info["shards"] == "2"
            assert sum(int(info[f"worker_{i}_keys"]) for i in range(2)) == int(info["keys"]) == 7
            c.close()
        with serve(d+"/periodic", mode="periodic", flush_ms=25) as (port, p):
            c = Client(port)
            assert c("CONFIG","GET","tower-flush-ms")==[b"tower-flush-ms",b"25"]
            assert c("SET","published","yes")==b"+OK"
            deadline=time.monotonic()+5
            while b"commit_generations:2\r\n" not in c("INFO"):
                assert time.monotonic()<deadline
                time.sleep(.02)
            p.kill()
            p.wait()
            c.close()
        with serve(d+"/periodic") as (port,_):
            c=Client(port)
            assert c("GET","published")==b"yes"
            c.close()
        with serve(d+"/cached", shards=2, mode="periodic", cache_mib=1, reserve=True) as (port, _):
            c = Client(port)
            assert c("CONFIG", "GET", "tower-cache-mib") == [b"tower-cache-mib", b"1"]
            assert c("SET", "max", value) == b"+OK"
            assert c("GET", "max") == value
            info = c("INFO")
            assert b"reserve_checkpoint:1\r\n" in info
            assert b"cache_mib:2\r\n" in info and b"cache_page_hits:3\r\n" in info, info
            assert b"cache_page_misses:0\r\n" in info
            c.close()
        with serve(d+"/auth", password="example") as (port, _):
            c = Client(port)
            assert c("GET","k").startswith(b"-NOAUTH")
            assert c("AUTH","example") == b"+OK"
            assert c("PING") == b"+PONG"
            c.close()


if __name__ == "__main__":
    main()
