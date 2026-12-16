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
def serve(*options):
    port = free_port()
    proc = subprocess.Popen([sys.argv[1], "--nvme-tcp", sys.argv[2], "--durability", "durable",
                             "--keys", "128", "--port", str(port), *options],
                            stdout=subprocess.PIPE)
    clients = []
    try:
        assert b"ready" in proc.stdout.readline()
        for _ in range(4):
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
    options = ["--overlap-reads"] if overlap else []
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
