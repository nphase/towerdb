# SPDX-License-Identifier: BUSL-1.1
"""Compare socket progress with a 250 ms delay on every target read."""
from contextlib import closing
import os
from pathlib import Path
import secrets
import select
import sys
import time

from network import Client, encode, reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import serve


def connect():
    peer = Client(6380)
    assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
    return peer


env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
key, value = bytes(range(256)), bytes(range(256))*32
base = ["--cache-mib", "0", "--work-budgets", "--async-probes"]
keys = [key, "b", key, "missing", "c", "b", "missing2"]
prior = b"before"
for n, (engine, enabled) in enumerate((("native", False), ("native", True),
                                       ("seastar", True), ("seastar", False))):
    options = [*base, "--async-mget"] if enabled else base
    with serve(engine, env, n == 0, options) as (_, admin):
        if not n:
            for k, v in ((key, value), ("b", prior), ("c", b""), ("d", b"extra"), ("e", b"5"), ("f", b"6"),
                         ("g", b"7"), ("h", b"8")):
                assert admin.set(k, v)
        meta = admin.info()
        assert meta["async_mget"] == enabled and meta["cache_mib"] == 0
        assert meta["read_depth"] == 8 and meta["work_budgets"] and meta["keys"] == 8
        with closing(connect()) as batch, closing(connect()) as fast, closing(connect()) as writer:
            for i, extra in enumerate(([], [key, "b"], [key, "b", "d"],
                                       [key, "b", "d", "e", "f", "g", "h"], keys + ["b"], None)):
                paired = extra is None
                read = keys if paired else keys + extra
                values = {key: value, "b": prior, "c": b"", "d": b"extra",
                          "e": b"5", "f": b"6", "g": b"7", "h": b"8"}
                expected = [values.get(k) for k in read]
                if paired:
                    expected = [part for v in expected for part in (v, b":-2" if v is None else b":-1")]
                start = time.monotonic_ns()
                batch.socket.sendall(encode("TOWER.MGETPTTL" if paired else "MGET", *read))
                time.sleep(.04)
                assert not select.select([batch.socket], [], [], 0)[0]
                sent = time.monotonic_ns()
                assert fast("GET", "absent") is None
                elapsed = time.monotonic_ns() - sent
                pending = not select.select([batch.socket], [], [], 0)[0]
                if enabled:
                    assert pending, "independent miss waited behind the array"
                else:
                    assert elapsed >= 100_000_000, "synchronous control did not encounter the delay"
                next_value = f"{n}-{i}".encode()
                writer.socket.sendall(encode("SET", "b", next_value) + encode("GET", "b"))
                if enabled:
                    assert not select.select([writer.socket], [], [], .01)[0]
                assert reply(batch.stream) == expected
                total = time.monotonic_ns() - start
                assert reply(writer.stream) == b"+OK" and reply(writer.stream) == next_value
                prior = next_value
                print("PAIRED" if paired else "ARRAY", engine, int(enabled), len(read), elapsed, total, flush=True)
        meta = admin.info()
        if enabled:
            assert meta["mgets"] == 6 and meta["gets_during_mget"] == 6
            assert meta["mget_paired"] == 1
            assert meta["mget_reads"] == 24 and meta["mget_shared"] == 24
            assert meta["mget_collisions"] == 0
        else:
            assert "mgets" not in meta
with serve("native", env, False, [*base, "--async-mget"]) as (_, client):
    assert client.mget([key, "b", "c", "d", "missing"]) == [value, prior, b"", b"extra", None]
print("Native and Seastar delayed MGET, ordered updates and cross-runtime restarts passed", flush=True)
