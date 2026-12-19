# SPDX-License-Identifier: BUSL-1.1
"""Hold an overwrite read on the SPDK RAM target and verify actual socket progress."""
import os
from pathlib import Path
import secrets
import select
import signal
import sys
import time

from network import Client, encode, reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import serve


def connect():
    peer = Client(6380)
    assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
    return peer


def pending(writer, fast, data):
    writer.socket.sendall(encode("SET", key, data))
    # The target holds every read for 250 ms. A miss can finish without DMA.
    time.sleep(.04)
    assert fast("GET", "absent") is None
    assert not select.select([writer.socket], [], [], 0)[0]


env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
key, value = bytes(range(256)), bytes(range(256))*32
options = ["--cache-mib", "0", "--async-probes"]
for engine, first in (("native", True), ("seastar", False)):
    with serve(engine, env, first, options) as (proc, admin):
        if first:
            assert admin.mset({key: value, "cold": b"safe"})
        else:
            assert admin.get(key) == b"drained"
        writer, fast, reader, other = (connect() for _ in range(4))
        pending(writer, fast, value[::-1])
        reader.socket.sendall(encode("GET", key))
        other.socket.sendall(encode("GET", "cold"))
        assert not select.select([writer.socket, reader.socket], [], [], .01)[0]
        assert reply(writer.stream) == b"+OK"
        assert reply(reader.stream) == value[::-1] and reply(other.stream) == b"safe"
        meta = admin.info()
        assert meta["probe_reads"] == meta["gets_during_probe"] == 1
        pending(writer, fast, b"drained")
        writer.close()
        for peer in (fast, reader, other):
            peer.close()
        proc.terminate()
        assert proc.wait(10) == 0
    print(engine, "probe overlap, dependency and disconnected writer shutdown passed", flush=True)

with serve("native", env, False) as (_, client):
    assert not client.info()["async_probes"]
    assert client.mget([key, "cold"]) == [b"drained", b"safe"]
print("Native and Seastar probe restart checks passed", flush=True)

# Hold two independent old-value reads at the target. An index miss must
# complete before either SET, while a dependent GET must see the follower.
prior = [b"drained", b"safe"]
for engine in ("native", "seastar"):
    with serve(engine, env, False, [*options, "--group-sets", "4", "--group-probes"]) as (_, admin):
        assert admin.mget([key, "cold"]) == prior
        first, second, check, fast = (connect() for _ in range(4))
        prior = [engine.encode() + b"-first", engine.encode() + b"-second"]
        first.socket.sendall(encode("SET", key, prior[0]))
        time.sleep(.03)
        second.socket.sendall(encode("SET", "cold", prior[1]))
        time.sleep(.03)
        check.socket.sendall(encode("GET", "cold"))
        assert fast("GET", "never-set") is None
        assert not select.select([first.socket, second.socket, check.socket], [], [], .01)[0]
        assert reply(first.stream) == reply(second.stream) == b"+OK"
        assert reply(check.stream) == prior[1]
        meta = admin.info()
        assert meta["group_probes"] == meta["probe_reads"] == 1
        assert meta["group_probe_reads"] == meta["group_probe_joins"] == 1
        assert meta["group_probe_cached"] == 0
        assert meta["async_commits"] == meta["joined_sets"] == 1
        for peer in (first, second, check, fast):
            peer.close()
    print(engine, "parallel leader and follower reads, independent miss and dependent GET passed", flush=True)

with serve("native", env, False) as (_, client):
    assert not client.info()["group_probes"]
    assert client.mget([key, "cold"]) == prior
print("Cross-runtime grouped overwrite recovery passed", flush=True)

# Establish that the first connection has submitted its GET before sending
# the SET. A maintenance tick can close the early window. Retain every
# attempt, including any that could not overlap.
current = prior[0]
for arm, enabled in enumerate((False, True, True, False)):
    for engine in ("native", "seastar"):
        flags = [*options, "--work-budgets"]
        if enabled:
            flags.append("--early-probes")
        with serve(engine, env, False, flags, killed=True) as (proc, admin):
            assert admin.get(key) == current
            before, writer = connect(), connect()
            counters = admin.info()
            assert counters["early_probes"] == enabled and not counters.get("early_probe_reads")
            for n in range(3):
                sent = counters["async_gets"]
                previous = counters.get("early_probe_reads", 0)
                update = bytes([arm, n, len(engine), 0])*2048
                packet = encode("SET", key, update) + encode("GET", key)
                start = time.monotonic_ns()
                before.socket.sendall(encode("GET", key))
                while admin.info()["async_gets"] == sent:
                    assert time.monotonic_ns()-start < 5_000_000_000
                submit = time.monotonic_ns()
                writer.socket.sendall(packet)
                assert reply(before.stream) == current
                old = time.monotonic_ns()
                assert reply(writer.stream) == b"+OK"
                ack = time.monotonic_ns()
                assert reply(writer.stream) == update
                new = time.monotonic_ns()
                current = update
                counters = admin.info()
                issued = counters.get("early_probe_reads", 0)-previous
                assert 0 <= issued <= int(enabled) and not counters.get("early_probe_cached")
                assert counters["probe_reads"] == counters["async_commits"] == n+1
                print("OVERLAP", arm, engine, n, issued, submit-start, old-start,
                      ack-submit, new-submit, flush=True)
            assert bool(counters.get("early_probe_reads")) == enabled
            before.close()
            writer.close()
            proc.kill()
            assert proc.wait(10) == -signal.SIGKILL

with serve("native", env, False) as (_, client):
    assert not client.info()["early_probes"]
    assert client.mget([key, "cold"]) == [current, prior[1]]
print("Eight cold reopens after timed overwrite checks passed", flush=True)
