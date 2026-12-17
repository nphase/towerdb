# SPDX-License-Identifier: BUSL-1.1
"""Verify client-visible ordering with delayed SPDK write completions."""
import os
import select
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from network import Client, encode, free_port, reply


@contextmanager
def serve(*options, count=4):
    port = free_port()
    proc = subprocess.Popen([sys.argv[1], "--nvme-tcp", sys.argv[2], "--durability", "durable",
                             "--keys", "128", "--port", str(port), *options],
                            stdout=subprocess.PIPE)
    clients = []
    try:
        assert b"ready" in proc.stdout.readline()
        for _ in range(count):
            clients.append(Client(port))
            assert clients[-1]("PING") == b"+PONG"
        yield proc, clients
    finally:
        for client in clients:
            client.close()
        if proc.poll() is None:
            proc.terminate()
            assert proc.wait(10) == 0


warm = b"w" * 8192
cold = b"c" * 8192
with serve("--initialize") as (_, clients):
    assert clients[0]("MSET", "warm", warm, "cold", cold, "a", "0", "b", "0") == b"+OK"

for trial in (1, 2, 3):
    overlap = trial > 1
    options = ["--overlap-reads", "--async-writes"] if overlap else []
    with serve("--reactor", "--read-depth", "8", "--cache-mib", "1", *options) as (proc, clients):
        writer, hot, miss, dependent = clients
        assert hot("GET", "warm") == warm
        # The server visits accepted connections in fd order. Queue all
        # three requests while stopped, putting the writer first.
        os.kill(proc.pid, signal.SIGSTOP)
        try:
            assert os.WIFSTOPPED(os.waitpid(proc.pid, os.WUNTRACED)[1])
            writer.socket.sendall(encode("MSET", "a", trial, "b", trial))
            hot.socket.sendall(encode("GET", "warm"))
            miss.socket.sendall(encode("GET", "cold"))
        finally:
            started = time.monotonic()
            os.kill(proc.pid, signal.SIGCONT)
        assert reply(hot.stream) == warm
        hot_delay = time.monotonic() - started
        assert reply(miss.stream) == cold
        print("read delays", trial, hot_delay, time.monotonic() - started, flush=True)
        # No earlier responses are buffered on this socket. Check on the
        # wire before asking for a dependent key or reading the writer ACK.
        ready, _, _ = select.select([writer.socket], [], [], 0)
        if bool(ready) != (not overlap):
            print(dependent("INFO"), flush=True)
            raise AssertionError((trial, ready))
        if trial == 3:
            proc.kill()
            assert proc.wait(10) == -signal.SIGKILL
            assert writer.stream.read() == b""
            continue
        dependent.socket.sendall(encode("GET", "b"))
        assert reply(writer.stream) == b"+OK"
        assert reply(dependent.stream) == str(trial).encode()
        info = writer("INFO").splitlines()
        assert b"async_gets:2" in info
        if overlap:
            assert b"reactor_gets_completed_during_commit:2" in info
            assert b"reactor_gets_completed_during_data:2" in info
            assert b"async_data_writes:1" in info and b"async_data_pages:1" in info
            assert b"commit_queue_stops:1" in info
        print("SPDK delayed commit socket ordering passed, overlap =", overlap)

# A write may reach the RAM target before its completion reaches the host.
# The last acknowledged pair must survive, or both fields may advance.
time.sleep(.6)
with serve() as (_, clients):
    values = clients[0]("MGET", "a", "b", "warm", "cold")
    assert values[:2] in ([b"2", b"2"], [b"3", b"3"])
    assert values[2:] == [warm, cold]
    print("SPDK interrupted commit recovery passed, recovered pair", values[:2])

# Earlier sockets encounter dependencies before either independent GET.
# A SET to a new key and its pipelined GET also test order across commits.
with serve("--reactor", "--read-depth", "8", "--cache-mib", "1",
           "--overlap-reads", "--async-writes", count=8) as (proc, clients):
    writer, changed, size, stats, second, later, hot, miss = clients
    assert hot("GET", "warm") == warm
    os.kill(proc.pid, signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(proc.pid, os.WUNTRACED)[1])
        # Keep the whole MSET inside one 16 KiB receive. A larger frame
        # can let later sockets execute before the writer is parsed.
        frame = encode("MSET", "a", 4, "b", 4, "wide", b"x" * 8192, "wide", b"y" * 4096)
        assert len(frame) <= 16384
        writer.socket.sendall(frame)
        changed.socket.sendall(encode("GET", "b") + encode("GET", "a"))
        size.socket.sendall(encode("DBSIZE"))
        stats.socket.sendall(encode("INFO"))
        second.socket.sendall(encode("SET", "later", 5) + encode("GET", "later"))
        later.socket.sendall(encode("GET", "later"))
        hot.socket.sendall(encode("GET", "warm"))
        miss.socket.sendall(encode("GET", "cold"))
    finally:
        started = time.monotonic()
        os.kill(proc.pid, signal.SIGCONT)
    assert reply(hot.stream) == warm
    assert reply(miss.stream) == cold
    print("reads behind dependencies", time.monotonic() - started, flush=True)
    ready, _, _ = select.select([c.socket for c in clients[:6]], [], [], 0)
    assert not ready, "a dependent command stalled unrelated sockets"
    assert reply(writer.stream) == b"+OK"
    assert reply(changed.stream) == b"4" and reply(changed.stream) == b"4"
    assert reply(size.stream) == b":5"
    snapshot = reply(stats.stream).splitlines()
    assert b"keys:5" in snapshot and b"async_commits:1" in snapshot
    assert b"reactor_gets_completed_during_data:2" in snapshot
    assert b"async_data_writes:2" in snapshot and b"async_data_pages:5" in snapshot
    assert b"reactor_queue_peak:5" in snapshot and b"reactor_queue_depth:2" in snapshot
    assert b"reactor_commands_deferred:5" in snapshot
    assert reply(second.stream) == b"+OK" and reply(second.stream) == b"5"
    assert reply(later.stream) == b"5"
    info = writer("INFO").splitlines()
    assert b"async_commits:2" in info and b"keys:6" in info
    assert b"reactor_queue_depth:0" in info
    print("SPDK dependent commands and independent sockets passed")

with serve() as (_, clients):
    assert clients[0]("MGET", "a", "b", "wide", "later") == [b"4", b"4", b"y" * 4096, b"5"]
    print("SPDK multi-extent recovery passed")

# The first write is already publishing. The next three independent
# connections should share one publication, with the read waiting for all.
with serve("--reactor", "--read-depth", "8", "--cache-mib", "1",
           "--overlap-reads", "--async-writes", "--group-sets", "8", count=6) as (proc, clients):
    leader, a, b, overwrite, dependent, other = clients
    assert other("GET", "warm") == warm
    os.kill(proc.pid, signal.SIGSTOP)
    try:
        assert os.WIFSTOPPED(os.waitpid(proc.pid, os.WUNTRACED)[1])
        leader.socket.sendall(encode("SET", "start", "v"))
        a.socket.sendall(encode("SET", "ga", "first"))
        b.socket.sendall(encode("SET", "gb", cold) + encode("GET", "ga"))
        overwrite.socket.sendall(encode("SET", "ga", warm))
        dependent.socket.sendall(encode("GET", "ga"))
        other.socket.sendall(encode("GET", "warm"))
    finally:
        os.kill(proc.pid, signal.SIGCONT)
    assert reply(other.stream) == warm
    assert reply(leader.stream) == b"+OK"
    assert not select.select([c.socket for c in clients[1:5]], [], [], 0)[0]
    assert all(reply(c.stream) == b"+OK" for c in (a, b, overwrite))
    assert reply(dependent.stream) == warm and reply(b.stream) == warm
    info = leader("INFO").splitlines()
    for field in (b"async_commits:2", b"shared_commits:1", b"joined_sets:2",
                  b"largest_shared_commit:3", b"group_sets:8", b"reactor_queue_depth:0"):
        assert field in info, info

with serve() as (_, clients):
    assert clients[0]("MGET", "start", "ga", "gb") == [b"v", warm, cold]
    print("SPDK shared SET publication and recovery passed")
