# SPDX-License-Identifier: BUSL-1.1
"""Rate-controlled RESP loopback workload. Latency starts at intended arrival."""
import argparse
import asyncio
import json
import random
import time
from collections import Counter


def cmd(*fields):
    return b"*%d\r\n" % len(fields) + b"".join(
        b"$%d\r\n" % len(v)+v+b"\r\n" for v in fields)


async def receive(reader):
    line = await reader.readuntil(b"\r\n")
    if line.startswith(b"$") and line != b"$-1\r\n":
        return (await reader.readexactly(int(line[1:])+2))[:-2]
    return line[:-2]


def summary(histogram):
    total = sum(histogram.values())
    result = {"samples": total}
    done = 0
    for value, count in sorted(histogram.items()):
        done += count
        for p in (50, 99, 99.9, 99.99, 100):
            if done*100 >= total*p:
                result.setdefault(f"p{p}_us", value)
    return result


async def run(a):
    pairs = [await asyncio.open_connection("127.0.0.1", a.port) for _ in range(a.clients)]
    r,w = pairs[0]
    value = b"x"*a.bytes
    keys = [b"bench:"+str(i).encode() for i in range(a.keys)]
    for i in range(0,len(keys),64):
        for k in keys[i:i+64]:
            w.write(cmd(b"SET",k,value))
        await w.drain()
        for _ in keys[i:i+64]:
            if await receive(r) != b"+OK":
                raise RuntimeError("preload failed")
    metrics = {"GET": Counter(), "SET": Counter()}
    errors = Counter()
    start = time.perf_counter_ns()+100_000_000

    async def drive(i, reader, writer):
        rng = random.Random(42+i)
        for j in range(i,a.rate*a.seconds,a.clients):
            at = start+j*1_000_000_000//a.rate
            delay = at-time.perf_counter_ns()
            if delay > 0:
                await asyncio.sleep(delay/1e9)
            k = rng.choice(keys)
            op = "GET" if rng.randrange(100)<85 else "SET"
            writer.write(cmd(b"GET",k) if op=="GET" else cmd(b"SET",k,value))
            await writer.drain()
            result = await receive(reader)
            us = (time.perf_counter_ns()-at+999)//1000
            if result != (value if op=="GET" else b"+OK"):
                errors[op]+=1
            metrics[op][us]+=1
        writer.close()
        await writer.wait_closed()
    await asyncio.gather(*(drive(i,*p) for i,p in enumerate(pairs)))
    elapsed = (time.perf_counter_ns()-start)/1e9
    print(json.dumps({"configuration":vars(a),"elapsed_s":elapsed,"errors":dict(errors),
                      "ops_s":a.rate*a.seconds/elapsed,**{k:summary(v) for k,v in metrics.items()}}))
    return bool(errors)


parser=argparse.ArgumentParser(description=__doc__)
for name, default in dict(port=6380,clients=16,keys=1000,bytes=128,rate=5000,seconds=10).items():
    parser.add_argument("--"+name,type=int,default=default)
args=parser.parse_args()
if min(vars(args).values())<=0:
    parser.error("all options must be positive")
raise SystemExit(asyncio.run(asyncio.wait_for(run(args),timeout=2*args.seconds+120)))
