# SPDX-License-Identifier: BUSL-1.1
"""Requires redis-py and redis-server. Runs only on loopback with temporary data."""
import os
import sys
import subprocess
import tempfile
import time
import redis
from network import free_port, serve
from reactor_group import shard


def compare(d, port, shards, password=None):
    reference = free_port()
    p = subprocess.Popen(["redis-server","--bind","127.0.0.1","--port",str(reference),
                          "--save","","--dir",d,"--appendonly","no"],stdout=subprocess.DEVNULL)
    try:
        clients = [redis.Redis(port=reference, socket_timeout=5),
                   redis.Redis(port=port, password=password, socket_timeout=5)]
        for _ in range(100):
            try:
                if clients[0].ping():
                    break
            except redis.ConnectionError:
                time.sleep(.025)
        for i in range(100):
            key = b"key\x00"+str(i).encode()
            missing = next(k for k in (b"missing" + bytes([n]) for n in range(256))
                           if shard(k, shards) == shard(key, shards))
            results=[]
            for client in clients:
                pipe=client.pipeline(transaction=False)
                pipe.set(key,b"data\x00")
                pipe.get(key)
                pipe.set(key,b"ignored",nx=True)
                pipe.set(key,b"1",xx=True,ex=60)
                pipe.incrby(key,100)
                pipe.decrby(key,4)
                pipe.persist(key)
                pipe.ttl(key)
                pipe.mget([key,missing])
                pipe.exists(key,key)
                pipe.getdel(key)
                pipe.delete(key)
                results.append(pipe.execute())
            assert results[0]==results[1],results
        print("1200 differential commands passed")
        results = []
        for client in clients:
            pipe = client.pipeline(transaction=False)
            pipe.execute_command("MSETNX", key, b"early", key, b"last")
            pipe.msetnx({missing: b"absent", key: b"conflict"})
            pipe.mget([key, missing])
            pipe.delete(key)
            pipe.msetnx({key: bytes(8192), missing: b"\x00"})
            pipe.mget([key, missing])
            pipe.delete(key, missing)
            results.append(pipe.execute())
        assert results[0] == results[1]
        print("7 MSETNX and dependent command comparisons passed")
        # Compare result vs rejection, then check whether the old key survived.
        # Redis error text varies across versions.
        boundary = ("-9223372036854775809", "-9223372036854775808", "-9223372036854776",
                    "-9223372036854775", "-1", "-0", "00", "-01", "01", "+1", "0", "60000",
                    "9223372036854775", "9223372036854775807", "9223372036854775808")
        for op in ("EXPIRE", "PEXPIRE", "EX", "PX"):
            for value in boundary:
                results = []
                for client in clients:
                    client.set("edge", "old")
                    args = (("SET", "edge", "new", op, value) if op in ("EX", "PX")
                            else (op, "edge", value))
                    try:
                        result = client.execute_command(*args)
                    except redis.ResponseError:
                        result = "error"
                    results.append((result, client.get("edge")))
                assert results[0] == results[1], (op, value, results)
        print("60 expiry boundary comparisons passed")
    finally:
        p.terminate()
        p.wait(5)


if __name__ == "__main__":
    group = "--reactor-group" in sys.argv
    if group and hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
        print("two allowed CPUs required for group comparison")
        sys.exit(0)
    with tempfile.TemporaryDirectory() as d, serve(d+"/db", mode="periodic", shards=2 if group else 1,
                                                 reactor=group or "--reactor" in sys.argv,
                                                 reply_slots="--reply-slots" in sys.argv) as (port, _):
        compare(d, port, 2 if group else 1)
