# SPDX-License-Identifier: BUSL-1.1
"""Load or verify a contiguous range of the IDs used by route_counts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import os
from pathlib import Path
import secrets
import sqlite3
import sys
import threading
import time

import redis
import capacity_journal as progress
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


def preflight(client, first, count, workers):
    bounds(first, count)
    require(1 <= workers <= 64, "expected 1 to 64 workers")
    require(client.info().get("durability") == "durable", "expected durable acknowledgments")


def transfer(client, first, count, seed, workers, load, present=None):
    # During reconciliation only, one byte per ID in the unfinished chunk.
    # Batches are disjoint so workers never update the same position.
    stop = threading.Event()

    def run(worker):
        done = 0
        try:
            with client.pipeline(transaction=False) as pipe:
                for ids in batches(first, count, workers, worker):
                    if stop.is_set():
                        break
                    if load and present is not None:
                        ids = [i for i in ids if not present[i - first]]
                        if not ids:
                            continue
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
                        elif present is not None and reply is None:
                            continue
                        else:
                            require(reply == value(seed, i, 1), f"value mismatch at ID {i}")
                            if present is not None:
                                present[i - first] = 1
                        done += 1
            return done
        except BaseException:
            stop.set()
            raise

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return sum(pool.map(run, range(workers)))


def scan(client, first, count, seed, workers, load):
    preflight(client, first, count, workers)
    require(client.dbsize() == (0 if load else count), "unexpected initial key count")
    start = time.monotonic_ns()
    completed = transfer(client, first, count, seed, workers, load)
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


def populate(client, path, workers, new=None, *, report_progress=False):
    """Checkpoint only complete chunks. Never write into a completed range."""
    start = time.monotonic_ns()
    if new is not None:
        first, count, step = new
        state = progress.Progress(first, count, step, secrets.token_bytes(32))
        state.digest()
        preflight(client, first, count, workers)
        require(client.dbsize() == 0, "unexpected initial key count")
    with progress.journal(path, create=new is not None) as db:
        present = None
        reused = 0
        if new is not None:
            # Commit the generator seed and bounds before the first SET.
            progress.save(db, state)
        else:
            state = progress.read(db)
            preflight(client, state.first, state.count, workers)
            require(state.done < state.count, "load complete, use verify")
            tail = min(state.step, state.count - state.done)
            initial = client.dbsize()
            require(state.done <= initial <= state.done + tail, "unexpected key count on resume")
            if state.done:
                checked = transfer(client, state.first, state.done, state.seed, workers, False)
                require(checked == state.done, "incomplete checkpoint verification")
            if initial > state.done:
                present = bytearray(tail)
                reused = transfer(client, state.first + state.done, tail, state.seed,
                                  workers, False, present)
            require(state.done + reused == initial == client.dbsize(),
                    "unexpected keys outside unfinished chunk")
        prior = state.done
        written = 0
        while state.done < state.count:
            size = min(state.step, state.count - state.done)
            sent = transfer(client, state.first + state.done, size, state.seed, workers, True, present)
            require(sent + (sum(present) if present is not None else 0) == size and
                    client.dbsize() == state.done + size, "unexpected chunk key count")
            written += sent
            present = None
            state = replace(state, done=state.done + size)
            progress.save(db, state)
            if report_progress:
                print(f"checkpointed {state.done}/{state.count} keys", file=sys.stderr, flush=True)
        require(prior + reused + written == state.count, "incomplete population")
    return dict(action="load" if new is not None else "resume", workers=workers, first=state.first,
                count=state.count, payload_bytes=state.count * 8192, checkpoint_keys=state.step,
                checkpointed_before=prior, reused=reused, written=written,
                elapsed_ns=time.monotonic_ns() - start)


def verify_range(client, path, workers):
    with path.open("rb") as f:
        data = f.read(513)
    if data.startswith(progress.MAGIC):
        with progress.journal(path, readonly=True) as db:
            state = progress.read(db)
        require(state.done == state.count, "incomplete capacity witness")
        return scan(client, state.first, state.count, state.seed, workers, False)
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
    parser.add_argument("action", choices=["load", "resume", "verify"])
    parser.add_argument("witness", type=Path)
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("certs", type=Path)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--first", type=int)
    parser.add_argument("--count", type=int)
    parser.add_argument("--checkpoint-keys", type=int,
                        help="use a resumable SQLite witness and commit every N keys (1..1048576)")
    parser.add_argument("--socket-timeout", type=int, default=5,
                        help="read timeout in seconds for the offline population drill (1..300)")
    parser.add_argument("--progress", action="store_true", help="print durable cursor advances to stderr")
    args = parser.parse_args()
    if args.progress and (args.action == "verify" or
                          (args.action == "load" and args.checkpoint_keys is None)):
        parser.error("--progress needs a checkpointed load or resume")
    if not 1 <= args.socket_timeout <= 300:
        parser.error("--socket-timeout must be from 1 to 300 seconds")
    with connect(args, socket_timeout=args.socket_timeout) as client:
        if args.action == "load":
            if args.count is None:
                parser.error("load requires --count")
            if args.checkpoint_keys is None:
                report = load_range(client, args.witness, args.first or 0, args.count, args.workers)
            else:
                report = populate(client, args.witness, args.workers,
                                  (args.first or 0, args.count, args.checkpoint_keys),
                                  report_progress=args.progress)
        else:
            if any(v is not None for v in (args.first, args.count, args.checkpoint_keys)):
                parser.error("resume and verify read the entire range from the witness")
            if args.action == "resume":
                report = populate(client, args.witness, args.workers, report_progress=args.progress)
            else:
                report = verify_range(client, args.witness, args.workers)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, redis.RedisError, sqlite3.Error, ValueError) as error:
        sys.exit(f"capacity check stopped: {error}")
