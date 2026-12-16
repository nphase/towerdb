# SPDX-License-Identifier: BUSL-1.1
"""Requires redis-py and redis-server. Runs only on loopback with temporary data."""
import subprocess
import tempfile
import time
import redis
from network import free_port, serve

with tempfile.TemporaryDirectory() as d, serve(d+"/db", mode="periodic") as (port, _):
    reference = free_port()
    p = subprocess.Popen(["redis-server","--bind","127.0.0.1","--port",str(reference),
                          "--save","","--dir",d,"--appendonly","no"],stdout=subprocess.DEVNULL)
    try:
        clients = [redis.Redis(port=n, socket_timeout=5) for n in (reference,port)]
        for _ in range(100):
            try:
                if clients[0].ping():
                    break
            except redis.ConnectionError:
                time.sleep(.025)
        for i in range(100):
            key = b"key\x00"+str(i).encode()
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
                pipe.mget([key,b"missing"])
                pipe.exists(key,key)
                pipe.getdel(key)
                pipe.delete(key)
                results.append(pipe.execute())
            assert results[0]==results[1],results
        print("1200 differential commands passed")
    finally:
        p.terminate()
        p.wait(5)
