# SPDX-License-Identifier: BUSL-1.1
"""Load or verify a contiguous range of the IDs used by route_counts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import secrets
import sys
import threading
import time

import redis
from powercheck import connect, require, value

LIMIT = 100_000_000_000
BATCH = 16


def bounds(first, count):
    require(type(first) is int and type(count) is int and first >= 0 and
            1 <= count <= LIMIT - first, "range outside 100B population")


def batches(first, count, workers, worker):
    end = first + count
    for start in range(first + worker * BATCH, end, workers * BATCH):
        yield range(start, min(start + BATCH, end))


def scan(client, first, count, seed, workers, load):
    # Keep one pipeline per worker, never a queue of futures per key or batch.
    bounds(first, count)
    require(1 <= workers <= 64, "expected 1 to 64 workers")
    require(client.info().get("durability") == "durable", "expected durable acknowledgments")
    require(client.dbsize() == (0 if load else count), "unexpected initial key count")
    stop = threading.Event()

    def run(worker):
        done = 0
        try:
            with client.pipeline(transaction=False) as pipe:
                for ids in batches(first, count, workers, worker):
                    if stop.is_set():
                        break
                    for i in ids:
                        k = i.to_bytes(8, "little")
                        if load:
                            pipe.set(k, value(seed, i, 1), nx=True)
                        else:
                            pipe.get(k)
                    replies = pipe.execute()
                    require(len(replies) == len(ids), "incomplete pipeline")
                    for i, reply in zip(ids, replies):
                        if load:
                            require(reply is True, f"SET NX failed at ID {i}")
                        else:
                            require(reply == value(seed, i, 1), f"value mismatch at ID {i}")
                    done += len(ids)
            return done
        except BaseException:
            stop.set()
            raise

    start = time.monotonic_ns()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        completed = sum(pool.map(run, range(workers)))
    elapsed = time.monotonic_ns() - start
    require(completed == count and client.dbsize() == count, "unexpected final key count")
    return dict(first=first, count=completed, payload_bytes=count * 8192,
                workers=workers, elapsed_ns=elapsed, action="load" if load else "verify")


def load_range(client, path, first, count, workers):
    bounds(first, count)
    seed = secrets.token_bytes(32)
    # Reserve the file before issuing any writes. A failed scan leaves an
    # empty file, never a witness that could pass verification.
    with path.open("x", encoding="ascii") as out:
        report = scan(client, first, count, seed, workers, True)
        json.dump(dict(format=1, first=first, count=count, seed=seed.hex()), out)
        out.flush()
        os.fsync(out.fileno())
    return report


def verify_range(client, path, workers):
    with path.open("rb") as f:
        data = f.read(513)
    require(0 < len(data) <= 512, "empty or oversize capacity witness")
    row = json.loads(data)
    require(isinstance(row, dict) and set(row) == {"format", "first", "count", "seed"} and
            type(row["format"]) is int and row["format"] == 1 and
            isinstance(row["seed"], str) and len(row["seed"]) == 64, "invalid capacity witness")
    seed = bytes.fromhex(row["seed"])
    require(len(seed) == 32, "invalid seed")
    return scan(client, row["first"], row["count"], seed, workers, False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["load", "verify"])
    parser.add_argument("witness", type=Path)
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("certs", type=Path)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--first", type=int)
    parser.add_argument("--count", type=int)
    args = parser.parse_args()
    with connect(args) as client:
        if args.action == "load":
            if args.count is None:
                parser.error("load requires --count")
            report = load_range(client, args.witness, args.first or 0, args.count, args.workers)
        else:
            if args.first is not None or args.count is not None:
                parser.error("verify reads the entire range from the witness")
            report = verify_range(client, args.witness, args.workers)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, redis.RedisError, ValueError) as error:
        sys.exit(f"capacity check stopped: {error}")
