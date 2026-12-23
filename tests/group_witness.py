# SPDX-License-Identifier: BUSL-1.1
"""Crash an isolated server and check whole-command ambiguity on two owners."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
from threading import Barrier

import redis
from network import serve

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from group_witness import history, members, owner, roster, value, verify, write
from powercheck import ledger


def reject(reason, call, *args):
    try:
        call(*args)
    except ValueError as exc:
        assert reason in str(exc), exc
    else:
        raise AssertionError("accepted " + reason)


def cut(path, db, verb, last):
    # Both owners are in the same round. Owner 0 applies its command
    # then loses the response. Owner 1 loses the connection before send.
    with serve(path, shards=2, reactor=True, ring=True) as (port, server), redis.Redis(port=port) as client:
        barrier = Barrier(2, timeout=5)
        original = getattr(client, verb)
        seen = [0, 0]

        def drop(*args):
            k = args[0] if verb == "delete" else next(iter(args[0]))
            lane = owner(k, 2)
            seen[lane] += 1
            if verb == "msetnx" and seen[lane] <= 2:
                return original(*args)
            barrier.wait()
            if lane:
                raise redis.TimeoutError("before send")
            assert original(*args) == (7 if verb == "delete" else 1)
            server.kill()
            assert server.wait(5) == -9
            raise redis.ConnectionError("after commit")

        setattr(client, verb, drop)
        reject(f"lost reply in round {last}, unresolved=2", write, client, db, 2, 10)
    with closing(ledger(db, False)) as record:
        seed, shards, groups, step, unresolved = history(record)
        assert (shards, groups, step, unresolved) == (2, 2, last, {0, 1})
    with serve(path, shards=2, reactor=True, ring=True) as (port, _), redis.Redis(port=port) as client:
        result = verify(client, db)
        assert result["prior"] == result["applied"] == 1 and result["prior_owners"] == [1]
        assert result["recorded"] == 2*(last-1) and result["checked"] == 28
        buckets = roster(seed, 2, 2)
        for k, _ in (buckets[0][0], members(buckets[1], 1)[0]):
            data = client.get(k)
            if data is not None:
                assert client.set(k, data, px=60000)
                reject("unexpected expiry", verify, client, db)
                assert client.set(k, data)
        # Replacing just one member by its other legal value is still a tear.
        k, index = members(buckets[0], 0)[0]
        if verb == "msetnx":
            assert client.delete(k) == 1
        else:
            assert client.set(k, value(seed, index, last-2))
        reject("recovery mismatch", verify, client, db)
        if verb == "delete":
            assert client.delete(k) == 1
        else:
            assert client.set(k, value(seed, index, last))
        verify(client, db)
        # Only the last group of each owner may be ambiguous.
        old, _ = members(buckets[1], 1)[0]
        client.set(old, b"torn")
        reject("recovery mismatch", verify, client, db)
    with closing(sqlite3.connect(db)) as record:
        record.execute("DELETE FROM events WHERE step=? AND lane=1", (last,))
        reject("incomplete round", history, record)
        record.rollback()
        record.execute("UPDATE events SET ack=0 WHERE step=1 AND lane=0")
        reject("invalid witness sequence", history, record)


def guards(root):
    db = root / "witness.db"
    with serve(str(root/"guards"), reactor=True) as (port, _), redis.Redis(port=port) as client:
        reject("geometry", write, client, db, 0, 100)
        reject("geometry", write, client, db, 2, 1)
        assert not db.exists()
        write(client, db, 2, 6)
        assert client.dbsize() == 1  # Empty data set, but the run key must survive.
        assert verify(client, db)["live"] == 0
        reject("empty", write, client, root / "second.db", 1, 1)
        with closing(ledger(db, False)) as record:
            seed, *_ = history(record)
        client.set(b"unexpected", b"key")
        reject("unexpected recovered", verify, client, db)
        client.delete(b"unexpected", roster(seed, 1, 2)[0][0][0])
        reject("missing run key", verify, client, db)
        try:
            write(client, db, 1, 1)
        except FileExistsError:
            pass
        else:
            raise AssertionError("overwrote a witness")
        client.msetnx = lambda _: False
        rejected = root / "rejected.db"
        reject("rejected operation", write, client, rejected, 1, 1)
        reject("rejected or invalid", verify, client, rejected)


evidence = Path(__file__).resolve().parents[1] / "docs/results/docker-group-cut.jsonl"
if evidence.exists():
    trials = [json.loads(line) for line in evidence.read_text().splitlines()]
    assert [r["verb"] for r in trials] == ["msetnx", "mset", "delete"]
    for row, steps, live in zip(trials, (49, 57, 65), (21, 224, 203)):
        assert row["rounds"] == steps and row["recorded"] == 4*steps-2
        assert row["owners"] == row["anchors"] == 4 and row["checked"] == 224
        assert row["unresolved"] == 2 and row["applied"] == row["prior"] == 1
        assert row["prior_owners"] == [3] and row["live"] == live
        assert row["generations"] >= 8 + row["recorded"] + row["applied"]
        assert len(row["written"]) == 4 and all(b > 0 and b % 4096 == 0 for b in row["written"])

rotated = evidence.with_name("docker-rotated-cut.jsonl")
if rotated.exists():
    groups = [json.loads(line) for line in rotated.read_text().splitlines()]
    sets = groups.pop()
    assert sets["verb"] == "set" and sets["recorded"] == 8192 and sets["checked"] == 512
    assert len(sets["generations"]) == 4 and sum(sets["generations"]) == 8196
    assert all(g > 512 and (g-1) % 16 == 0 for g in sets["generations"])
    assert [r["verb"] for r in groups] == ["mset", "delete", "msetnx", "mset"]
    for generation, row in enumerate(groups, 511):
        assert row["rounds"] == generation-2 and row["recorded"] == 4*row["rounds"]-2
        assert row["owners"] == row["anchors"] == 4 and row["checked"] == 28
        assert row["unresolved"] == 2 and row["applied"] == row["prior"] == 1
        assert row["prior_owners"] == [3] and row["generations"] == [generation]*3 + [generation-1]
        assert row["live"] == {"mset": 28, "delete": 7, "msetnx": 21}[row["verb"]]

with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    guards(root)
    if not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) >= 2:
        for verb, step in (("mset", 3), ("delete", 5), ("msetnx", 7)):
            cut(tmp + "/" + verb, root / (verb + ".db"), verb, step)
        print("verified atomic insert, overwrite and delete after lost replies and server loss")
