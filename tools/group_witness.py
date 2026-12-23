# SPDX-License-Identifier: BUSL-1.1
"""Witness concurrent owner-local atomic writes from an independently powered client."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
import json
from pathlib import Path
import secrets
import sqlite3
import sys

import redis

from live_capacity import GROUP, owner
from powercheck import connect, key, ledger, require, value
from recovery_reads import read_batch


def geometry(shards, groups, rounds):
    require(all(type(n) is int for n in (shards, groups, rounds)) and
            1 <= shards <= 64 and 1 <= groups <= 128 and
            groups <= rounds <= 10_000_000 // shards, "invalid witness geometry")


def roster(seed, shards, groups):
    """The first key on each owner is an immutable run identifier."""
    need = 1 + groups * GROUP
    buckets = [[] for _ in range(shards)]
    remaining = shards * need
    candidate = 0
    while remaining:
        k = key(seed, candidate)
        bucket = buckets[owner(k, shards)]
        if len(bucket) < need:
            bucket.append((k, candidate))
            remaining -= 1
        candidate += 1
    return buckets


def members(bucket, group):
    start = 1 + group * GROUP
    return bucket[start:start+GROUP]


def expected(seed, batch, step, groups):
    if step <= 0 or (step-1)//groups % 3 == 2:
        return [None] * GROUP
    return [value(seed, index, step) for _, index in batch]


def mutate(client, seed, bucket, step, groups):
    batch = members(bucket, (step-1) % groups)
    phase = (step-1)//groups % 3
    if phase == 2:
        return client.delete(*(k for k, _ in batch)) == GROUP
    pairs = {k: value(seed, index, step) for k, index in batch}
    if phase == 0:
        return client.msetnx(pairs) is True
    return client.mset(pairs) is True


def server(client):
    info = client.info()
    require(info.get("durability") == "durable", "expected durable acknowledgments")
    return info["shards"]


def write(client, path, groups, rounds):
    shards = server(client)
    geometry(shards, groups, rounds)
    require(client.dbsize() == 0, "drill requires an empty, isolated fixture")
    seed = secrets.token_bytes(32)
    buckets = roster(seed, shards, groups)
    with closing(ledger(path, True)) as db:
        with db:
            db.execute("CREATE TABLE drill (seed BLOB, shards INTEGER, groups_per_owner INTEGER, rounds INTEGER)")
            db.execute("CREATE TABLE events (step INTEGER, lane INTEGER, ack INTEGER NOT NULL,"
                       " PRIMARY KEY(step,lane)) WITHOUT ROWID")
            db.execute("INSERT INTO drill VALUES (?,?,?,?)", (seed, shards, groups, rounds))
        for bucket in buckets:
            k, index = bucket[0]
            require(client.set(k, value(seed, index, 0), nx=True) is True, "run key failed")
        with ThreadPoolExecutor(max_workers=shards) as pool:
            for step in range(1, rounds+1):
                # Commit all intents before submitting any work. The thread
                # consuming replies is the only SQLite writer.
                with db:
                    db.executemany("INSERT INTO events VALUES (?,?,0)",
                                   ((step, i) for i in range(shards)))
                pending = {pool.submit(mutate, client, seed, bucket, step, groups): i
                           for i, bucket in enumerate(buckets)}
                unresolved = rejected = 0
                for task in as_completed(pending):
                    try:
                        ok = task.result()
                    except (redis.exceptions.AuthenticationError, redis.exceptions.BusyLoadingError):
                        ok = False
                    except (redis.ConnectionError, redis.TimeoutError):
                        unresolved += 1
                        continue
                    except redis.RedisError:
                        ok = False
                    with db:
                        db.execute("UPDATE events SET ack=? WHERE step=? AND lane=?",
                                   (1 if ok else -1, step, pending[task]))
                    rejected += not ok
                # Record replies from the other lanes even if one lost its
                # connection. A known rejection invalidates the run.
                require(not rejected, f"rejected operation in round {step}")
                require(not unresolved, f"lost reply in round {step}, unresolved={unresolved}")
                if step == 1 or step % 100 == 0 or step == rounds:
                    print(f"round={step} recorded={step*shards}", flush=True)


def history(db):
    require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "damaged witness")
    (seed, shards, groups, rounds), = db.execute("SELECT * FROM drill")
    require(isinstance(seed, bytes) and len(seed) == 32, "invalid witness seed")
    geometry(shards, groups, rounds)
    issued = acked = 0
    unresolved = set()
    for step, lane, ack in db.execute("SELECT step,lane,ack FROM events ORDER BY step,lane"):
        require(type(step) is type(lane) is type(ack) is int and step <= rounds and
                (step, lane) == (issued//shards + 1, issued % shards) and
                (lane != 0 or not unresolved), "invalid witness sequence")
        require(ack in (0, 1), "rejected or invalid witness operation")
        if not ack:
            unresolved.add(lane)
        issued += 1
        acked += ack
    require(issued % shards == 0 and acked, "incomplete round or no recorded acknowledgments")
    return seed, shards, groups, issued//shards, unresolved


def verify(client, path):
    with closing(ledger(path, False)) as db:
        seed, shards, groups, last, pending = history(db)
    require(server(client) == shards, "changed owner count")
    prior = []
    live = 0
    for lane, bucket in enumerate(roster(seed, shards, groups)):
        k, index = bucket[0]
        with client.pipeline(transaction=False) as pipe:
            anchor, = read_batch(pipe, [k], context=f"owner {lane} run key")
        require(anchor == value(seed, index, 0), f"missing run key on owner {lane}")
        for group in range(groups):
            batch = members(bucket, group)
            step = last - (last-1-group) % groups
            with client.pipeline(transaction=False) as pipe:
                got = read_batch(pipe, (k for k, _ in batch), grouped=True,
                                 context=f"owner {lane} group {group}")
            if got != expected(seed, batch, step, groups):
                # Ambiguity is per command, never per key. A mixture of
                # complete old and new values is a torn publication.
                require(lane in pending and step == last and
                        got == expected(seed, batch, step-groups, groups),
                        f"recovery mismatch owner={lane} group={group} last_issue={step}")
                prior.append(lane)
            live += sum(v is not None for v in got)
    require(client.dbsize() == live + shards, "unexpected recovered key count")
    return dict(owners=shards, rounds=last, recorded=last*shards-len(pending),
                unresolved=len(pending), prior=len(prior), applied=len(pending)-len(prior),
                prior_owners=prior,
                checked=groups*shards*GROUP, live=live, anchors=shards)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("write", "verify"))
    parser.add_argument("ledger", type=Path)
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("certs", type=Path)
    parser.add_argument("--groups", type=int, default=16, help="seven-key groups per owner")
    parser.add_argument("--rounds", type=int, default=1000)
    args = parser.parse_args()
    with connect(args) as client:
        if args.action == "write":
            write(client, args.ledger, args.groups, args.rounds)
        else:
            print(json.dumps(verify(client, args.ledger), sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, sqlite3.Error, redis.RedisError, KeyError, ValueError) as error:
        sys.exit(f"drill stopped: {error}")
