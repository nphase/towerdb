# SPDX-License-Identifier: BUSL-1.1
"""Use only on the fresh RAM namespace created by stall.sh."""
import os
from pathlib import Path
import secrets
import signal
import sys
from network import Client, encode, reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import serve


env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
key, value = bytes(range(256)), bytes(range(256)) * 32
for i in range(32):
    with serve("seastar", env, not i) as (proc, client):
        if i:
            assert client.get(key) == bytes([i-1]) + value[1:]
        s = Client(6380)
        assert s("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
        new = bytes([i]) + value[1:]
        s.socket.sendall(encode("SET", key, new) + encode("GET", key))
        assert reply(s.stream) == b"+OK" and reply(s.stream) == new
        if i % 4 < 2:
            s.close()
        proc.send_signal(signal.SIGTERM if i % 2 else signal.SIGINT)
        assert proc.wait(10) == 0
        if i % 4 >= 2:
            s.close()
with serve("native", env, False) as (_, client):
    assert client.get(key) == new
print("32 single-shard SPDK signal and recovery cycles passed")
