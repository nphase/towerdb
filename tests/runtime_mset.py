# SPDX-License-Identifier: BUSL-1.1
"""Crash MSET and MSETNX after each write to a powered, delayed SPDK target."""
from contextlib import closing
import json
import select
import signal
import time

from network import Client, encode, reply
from runtime_sets import env, serve, written


def verify(client, known):
    assert client.dbsize() == sum(v is not None for v in known.values())
    keys = list(known)
    for i in range(0, len(keys), 7):
        group = keys[i:i+7]
        assert client.mget(group) == [known[k] for k in group]


def trial(engine, op, cut, keys, known, serial):
    values = [bytes([serial, i]) + bytes([i]) * 8190 for i in range(7)]
    args = [v for pair in zip(keys, values) for v in pair]
    for key, value in zip(keys, values):
        assert (known.setdefault(key, None) is None) == (op == "MSETNX")
        assert known[key] != value
    with serve(engine, env, serial == 0, ["--ring", "--coalesce-mset"], killed=True) as (proc, admin):
        verify(admin, known)
        assert admin.info()["coalesce_mset"] == 1
        with closing(Client(6380)) as peer:
            assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
            start, pages = written()
            peer.socket.sendall(encode(op, *args))
            if cut:
                # Delay is on completion. Observe the actual backing store
                # while the write is still outstanding on the server.
                deadline = time.monotonic() + 3
                while written()[0] < start + cut:
                    assert time.monotonic() < deadline
                    time.sleep(.001)
                assert not select.select([peer.socket], [], [], 0)[0]
            else:
                assert reply(peer.stream) == (b":1" if op == "MSETNX" else b"+OK")
                assert peer("MSETNX", b"blocked", b"x", keys[-1], b"conflict") == b":0"
                assert peer("GET", b"blocked") is None
                info = admin.info()
                assert (info["mset_extents"], info["mset_commands"], info["mset_commits"]) == (7, 2, 1)
            proc.send_signal(signal.SIGKILL)
            assert proc.wait(10) == -signal.SIGKILL
            total, end = written()
            assert (total-start, end-pages) == (cut or 3, {1: 12, 2: 21}.get(cut, 22))
    # The descriptor already reached this powered device at cut 3.
    published = cut not in (1, 2)
    if published:
        known.update(zip(keys, values))
    other = "native" if engine == "seastar" else "seastar"
    with serve(other, env, False, ["--ring", "--cache-mib", "0"]) as (_, admin):
        assert admin.info()["coalesce_mset"] == 0
        verify(admin, known)
    print("MSET_RESULT", json.dumps(dict(engine=engine, op=op, cut=cut, acknowledged=not cut,
          published=published, writes=total-start, pages=end-pages, reopened=other, checked=len(known))),
          flush=True)


if __name__ == "__main__":
    known = {}
    serial = 0
    for op in ("MSETNX", "MSET"):
        for cut in (1, 2, 3, 0):
            for engine in ("native", "seastar"):
                if op == "MSETNX":
                    keys = [bytes([serial, i]) + bytes(254) for i in range(7)]
                trial(engine, op, cut, keys, known, serial)
                serial += 1
