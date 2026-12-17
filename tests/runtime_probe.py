# SPDX-License-Identifier: BUSL-1.1
"""Hold an overwrite read on the SPDK RAM target and verify actual socket progress."""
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
