# SPDX-License-Identifier: BUSL-1.1
"""Load or verify a contiguous range of the IDs used by route_counts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from itertools import islice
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
import capacity_plan
import native_scan
import scan_journal
from powercheck import connect, require, value
from recovery_reads import read_batch, read_only_id

LIMIT = capacity_plan.LIMIT
BATCH = 16
# Eight full payloads alone reach the 64 KiB RESP frame limit.
GROUP = 7


def bounds(first, count):
    require(type(first) is int and type(count) is int and first >= 0 and
            1 <= count <= LIMIT - first, "range outside 100B population")


def batches(first, count, workers, worker):
    end = first + count
    for start in range(first + worker * BATCH, end, workers * BATCH):
        yield range(start, min(start + BATCH, end))


def preflight(client, first, count, workers, routes=None):
    bounds(first, count)
    require(1 <= workers <= 64, "expected 1 to 64 workers")
    info = client.info()
    require(info.get("durability") == "durable", "expected durable acknowledgments")
    if routes is not None:
        return capacity_plan.layout(routes, first, count, info)


def route_result(client, sizing):
    if sizing is None:
        return {}
    return {"routing": capacity_plan.match(sizing, client.info())}


def owner(key, shards):
    """Match owner_for in src/store.hpp, including 64-bit overflow."""
    mask = (1 << 64) - 1
    h = 14695981039346656037
    for byte in key:
        h = ((h ^ byte) * 1099511628211) & mask
    h = ((h ^ (h >> 33)) * 0xff51afd7ed558ccd) & mask
    h = ((h ^ (h >> 33)) * 0xc4ceb9fe1a85ec53) & mask
    return ((h ^ (h >> 33)) >> 48) % shards


def insert_groups(first, count, workers, worker, shards, present):
    """Keep up to six unsubmitted IDs per owner across worker batches."""
    pending = [[] for _ in range(shards)]
    for ids in batches(first, count, workers, worker):
        for i in ids:
            if present is not None and present[i - first]:
                continue
            key = i.to_bytes(8, "little")
            slot = owner(key, shards)
            pending[slot].append((key, i))
            if len(pending[slot]) == GROUP:
                yield slot, pending[slot]
                pending[slot] = []
    for slot, pairs in enumerate(pending):
        if pairs:
            yield slot, pairs


def grouped_insert(client, first, count, seed, workers, present, publications):
    stop = threading.Event()
    failure_lock = threading.Lock()
    failures = []

    def run(worker):
        commands = [0] * len(publications)
        done = 0
        try:
            groups = insert_groups(first, count, workers, worker, len(commands), present)
            with client.pipeline(transaction=False) as pipe:
                while not stop.is_set():
                    # Bound outstanding bytes to two requests per connection.
                    pending = list(islice(groups, 2))
                    if not pending:
                        break
                    for _, pairs in pending:
                        pipe.msetnx({key: value(seed, i, 1) for key, i in pairs})
                    sent = time.monotonic_ns()
                    try:
                        replies = pipe.execute()
                    except (redis.RedisError, OSError) as exc:
                        # Some commands may already be durable. Do not retry
                        # or advance the journal until resume reconciles them.
                        stop.set()
                        report = dict(worker=worker, chunk_first=first, chunk_count=count,
                                      confirmed_by_worker=done, error=type(exc).__name__,
                                      elapsed_ns=time.monotonic_ns() - sent,
                                      groups=[dict(owner=slot, ids=[i for _, i in pairs])
                                              for slot, pairs in pending])
                        # Keep just the first reported failure. A driver error
                        # string can include command arguments or credentials.
                        with failure_lock:
                            if not failures:
                                failures.append(report)
                        break
                    require(len(replies) == len(pending), "incomplete MSETNX pipeline")
                    for (slot, pairs), reply in zip(pending, replies):
                        require(reply == 1, f"MSETNX conflict in group starting at ID {pairs[0][1]}")
                        done += len(pairs)
                        commands[slot] += 1
            return done, commands
        except BaseException:
            stop.set()
            raise

    completed = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for done, commands in pool.map(run, range(workers)):
            completed += done
            for slot, n in enumerate(commands):
                publications[slot] += n
    if failures:
        raise ValueError("unconfirmed MSETNX pipeline " + json.dumps(failures[0], sort_keys=True))
    return completed


def transfer(client, first, count, seed, workers, load, present=None, *, recovery_id=None):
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
                    if load:
                        for i in ids:
                            pipe.set(i.to_bytes(8, "little"), value(seed, i, 1), nx=True)
                        replies = pipe.execute()
                    else:
                        replies = read_batch(pipe, (i.to_bytes(8, "little") for i in ids),
                                             context=f"capacity scan starting at ID {ids[0]}",
                                             recovery_id=recovery_id)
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


def verify_loaded(client, first, count, seed, workers, native, *, complete, recovery_id=None, report=None):
    if native is None:
        return transfer(client, first, count, seed, workers, False, recovery_id=recovery_id)
    owners = client.info().get("shards")
    require(type(owners) is int and 1 <= owners <= 64, "invalid owner count")
    counts = native_scan.scan(native, first, count, seed, owners, workers, recovery_id=recovery_id)
    if "scan_resume" in counts:
        require(complete and report is not None, "checkpoints require full recovery verification")
        report["scan_resume"] = counts["scan_resume"]
    if complete:
        capacity_plan.match_counts(counts["keys"], client.info())
    return sum(counts["keys"])


def scan(client, first, count, seed, workers, load, routes=None, native=None, *, recovery_id=None):
    sizing = preflight(client, first, count, workers, routes)
    require(client.dbsize() == (0 if load else count), "unexpected initial key count")
    extra = {}
    start = time.monotonic_ns()
    completed = (transfer(client, first, count, seed, workers, True) if load else
                 verify_loaded(client, first, count, seed, workers, native, complete=True,
                               recovery_id=recovery_id, report=extra))
    elapsed = time.monotonic_ns() - start
    require(completed == count and client.dbsize() == count, "unexpected final key count")
    return dict(first=first, count=completed, payload_bytes=count * 8192,
                workers=workers, elapsed_ns=elapsed, action="load" if load else "verify",
                **route_result(client, sizing), **extra)


def load_range(client, path, first, count, workers, *, routes=None):
    bounds(first, count)
    seed = secrets.token_bytes(32)
    # Reserve the file before issuing any writes. A failed scan leaves an
    # empty file, never a witness that could pass verification.
    with path.open("x", encoding="ascii") as out:
        report = scan(client, first, count, seed, workers, True, routes)
        json.dump(dict(format=1, first=first, count=count, seed=seed.hex()), out)
        out.flush()
        os.fsync(out.fileno())
    return report


def populate(client, path, workers, new=None, *, report_progress=False, msetnx=False, routes=None, native=None):
    """Checkpoint only complete chunks. Never write into a completed range."""
    start = time.monotonic_ns()
    if new is not None:
        first, count, step = new
        state = progress.Progress(first, count, step, secrets.token_bytes(32))
        state.digest()
        sizing = preflight(client, first, count, workers, routes)
        require(client.dbsize() == 0, "unexpected initial key count")
    with progress.journal(path, create=new is not None) as db:
        present = None
        reused = 0
        if new is not None:
            # Commit the generator seed and bounds before the first SET.
            progress.save(db, state)
        else:
            state = progress.read(db)
            sizing = preflight(client, state.first, state.count, workers, routes)
            require(state.done < state.count, "load complete, use verify")
            tail = min(state.step, state.count - state.done)
            initial = client.dbsize()
            require(state.done <= initial <= state.done + tail, "unexpected key count on resume")
            if state.done:
                checked = verify_loaded(client, state.first, state.done, state.seed, workers, native,
                                        complete=False)
                require(checked == state.done, "incomplete checkpoint verification")
            if initial > state.done:
                present = bytearray(tail)
                reused = transfer(client, state.first + state.done, tail, state.seed,
                                  workers, False, present)
            require(state.done + reused == initial == client.dbsize(),
                    "unexpected keys outside unfinished chunk")
        prior = state.done
        publications = None
        if msetnx:
            shards = client.info().get("shards")
            require(type(shards) is int and 1 <= shards <= 64, "invalid owner count")
            publications = [0] * shards
        written = 0
        while state.done < state.count:
            size = min(state.step, state.count - state.done)
            start_id = state.first + state.done
            if msetnx:
                sent = grouped_insert(client, start_id, size, state.seed, workers, present, publications)
            else:
                sent = transfer(client, start_id, size, state.seed, workers, True, present)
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
                elapsed_ns=time.monotonic_ns() - start,
                **route_result(client, sizing),
                **({"msetnx_by_owner": publications} if msetnx else {}))


def verify_range(client, path, workers, *, routes=None, native=None, recovery_id=None):
    with path.open("rb") as f:
        data = f.read(513)
    if data.startswith(progress.MAGIC):
        with progress.journal(path, readonly=True) as db:
            state = progress.read(db)
        require(state.done == state.count, "incomplete capacity witness")
        return scan(client, state.first, state.count, state.seed, workers, False, routes, native,
                    recovery_id=recovery_id)
    require(0 < len(data) <= 512, "empty or oversize capacity witness")
    row = json.loads(data)
    require(isinstance(row, dict) and set(row) == {"format", "first", "count", "seed"} and
            type(row["format"]) is int and row["format"] == 1 and
            isinstance(row["seed"], str) and len(row["seed"]) == 64, "invalid capacity witness")
    seed = bytes.fromhex(row["seed"])
    require(len(seed) == 32, "invalid seed")
    return scan(client, row["first"], row["count"], seed, workers, False, routes, native,
                recovery_id=recovery_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["load", "resume", "verify"])
    parser.add_argument("--require-read-only", action="store_true", help="verify one read-only server start")
    scan_journal.arguments(parser)
    parser.add_argument("witness", type=Path)
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("certs", type=Path)
    parser.add_argument("--routes", type=Path,
                        help="check the routing histogram against ring limits and final owner counts")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--native-verifier",
                        help="path to live_verify for verify or the committed prefix on resume (5 s I/O timeout)")
    parser.add_argument("--paired-pttl", action="store_true", help="use TOWER.MGETPTTL with --native-verifier")
    parser.add_argument("--first", type=int)
    parser.add_argument("--count", type=int)
    parser.add_argument("--checkpoint-keys", type=int,
                        help="use a resumable SQLite witness and commit every N keys (1..1048576)")
    parser.add_argument("--socket-timeout", type=int, default=5,
                        help="read timeout in seconds for the offline population drill (1..300)")
    parser.add_argument("--msetnx", action="store_true",
                        help="insert up to seven full values per owner per command in a journaled load")
    parser.add_argument("--progress", action="store_true", help="print durable cursor advances to stderr")
    args = parser.parse_args()
    scan_journal.configure(parser, args)
    if args.require_read_only and args.action != "verify":
        parser.error("--require-read-only requires verify")
    native = args if args.native_verifier is not None else None
    if args.paired_pttl and not native:
        parser.error("--paired-pttl requires --native-verifier")
    if native and args.action == "load":
        parser.error("--native-verifier requires verify or resume")
    if (args.progress or args.msetnx) and (args.action == "verify" or
                                          (args.action == "load" and args.checkpoint_keys is None)):
        parser.error("--progress and --msetnx require a checkpointed load or resume")
    if not 1 <= args.socket_timeout <= 300:
        parser.error("--socket-timeout must be from 1 to 300 seconds")
    routes = capacity_plan.parse(args.routes.read_text()) if args.routes else None
    with connect(args, socket_timeout=args.socket_timeout) as client:
        if args.action == "load":
            if args.count is None:
                parser.error("load requires --count")
            if args.checkpoint_keys is None:
                report = load_range(client, args.witness, args.first or 0, args.count, args.workers,
                                    routes=routes)
            else:
                report = populate(client, args.witness, args.workers,
                                  (args.first or 0, args.count, args.checkpoint_keys),
                                  report_progress=args.progress, msetnx=args.msetnx, routes=routes)
        else:
            if any(v is not None for v in (args.first, args.count, args.checkpoint_keys)):
                parser.error("resume and verify read the entire range from the witness")
            if args.action == "resume":
                report = populate(client, args.witness, args.workers, report_progress=args.progress,
                                  msetnx=args.msetnx, routes=routes, native=native)
            else:
                marker = read_only_id(client.info()) if args.require_read_only else None
                report = verify_range(client, args.witness, args.workers, routes=routes, native=native,
                                      recovery_id=marker)
                if marker:
                    report["recovery_id"] = read_only_id(client.info(), marker)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, redis.RedisError, sqlite3.Error, ValueError) as error:
        sys.exit(f"capacity check stopped: {error}")
