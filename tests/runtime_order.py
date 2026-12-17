# SPDX-License-Identifier: BUSL-1.1
"""Observe pending SPDK publication without assuming fd ordering in Seastar."""
import os
from pathlib import Path
import secrets
import select
import socket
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
value = bytes(range(256)) * 32
with serve("seastar", env, True) as (proc, admin):
    assert admin.mset({"warm": value, "a": b"0", "b": b"0"})
    writer, dependent, fast = connect(), connect(), connect()
    assert fast("GET", "warm") == value
    before = admin.info()
    # The target delays each write completion by 300 ms. Issue the writer
    # first, then verify actual overlap using the server counters below.
    writer.socket.sendall(encode("MSET", "a", "1", "b", "1") + encode("GET", "b"))
    time.sleep(.04)
    dependent.socket.sendall(encode("GET", "a"))
    assert fast("GET", "warm") == value
    assert not select.select([writer.socket, dependent.socket], [], [], 0)[0]
    assert reply(writer.stream) == b"+OK" and reply(writer.stream) == b"1"
    assert reply(dependent.stream) == b"1"
    after = admin.info()
    for field in ("reactor_gets_completed_during_data", "commit_queue_stops", "async_commits"):
        assert after[field] > before[field], field
    # Disconnect an accepted writer and stop the process during publication.
    writer.socket.sendall(encode("MSET", "a", "2", "b", "2"))
    writer.socket.shutdown(socket.SHUT_WR)
    time.sleep(.05)
    assert fast("GET", "warm") == value
    assert not select.select([writer.socket], [], [], 0)[0]
    writer.close()
    dependent.close()
    fast.close()
    proc.terminate()
    assert proc.wait(10) == 0
with serve("native", env, False) as (_, client):
    assert client.mget(["a", "b", "warm"]) == [b"2", b"2", value]
print("Seastar delayed publication, independent progress, dependent order and shutdown drain passed")
