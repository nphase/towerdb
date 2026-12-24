# SPDX-License-Identifier: BUSL-1.1
"""Full payload comparison, restart and refusal controls on disposable files."""
import hashlib
import json
from pathlib import Path
import redis
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
from unittest.mock import Mock, patch
from network import encode, serve
from reactor_group import key_hash, shard

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from live_capacity import (LIMIT, batches, bounds, grouped_insert, insert_groups, load_range,
                           populate, progress, verify_range)
from powercheck import value as payload
from capacity_plan import plan
import uncertain_set
from recovery_reads import check_population


def histogram(first, n):
    bins = [0] * 65536
    for i in range(first, first+n):
        bins[key_hash(i.to_bytes(8, "little")) >> 48] += 1
    return dict(first=first, count=n, bins=bins)


if sys.argv[1] in ("--interrupt", "--interrupt-nx"):
    # The server has applied this pipeline but the loader has not yet
    # consumed the replies. The first 65-key chunk is already checkpointed.
    class Interrupted(redis.Redis):
        batches = 0

        def pipeline(self, *args, **kwargs):
            pipe = super().pipeline(*args, **kwargs)
            execute = pipe.execute

            def execute_and_die():
                replies = execute()
                self.batches += 1
                if self.batches == 7:
                    os.kill(os.getpid(), signal.SIGKILL)
                return replies

            pipe.execute = execute_and_die
            return pipe

    with Interrupted(port=int(sys.argv[2])) as client:
        populate(client, Path(sys.argv[3]), 1, (LIMIT - 213, 213, 65),
                 msetnx=sys.argv[1] == "--interrupt-nx")
    raise AssertionError("missed interruption")


def reject(reason, func, *args):
    try:
        func(*args)
    except ValueError as exc:
        assert reason in str(exc), exc
    else:
        raise AssertionError("accepted " + reason)


# A recovered database must contain exactly the surviving population.
# Exercise the full ID limit and a sweeper that needs two extra polls.
client = Mock()
client.dbsize.side_effect = [LIMIT, LIMIT-1, LIMIT-2]
with patch("recovery_reads.time.sleep") as sleep:
    check_population(client, LIMIT-2, LIMIT, 5000)
    assert sleep.call_count == 2
for count, wait in ((LIMIT-3, 5000), (LIMIT+1, 5000), (LIMIT, 0)):
    client.dbsize.side_effect = [count]
    reject("unexpected final key count", check_population, client, LIMIT-2, LIMIT, wait)
client.dbsize.side_effect = [LIMIT, LIMIT-1]
with patch("recovery_reads.time.monotonic_ns", side_effect=[0, 0, 10_000_000]), patch("recovery_reads.time.sleep"):
    reject("unexpected final key count", check_population, client, LIMIT-2, LIMIT, 10)
reject("invalid population", check_population, client, 1, 1, -1)
print("verified exact post-expiry counts and bounded sweep waits")

bounds(0, LIMIT)
for a, n in [(0, 0), (0, True), (-1, 2), (0, LIMIT + 1), (LIMIT, 1)]:
    reject("100B", bounds, a, n)
for n in (1, 15, 16, 17, 127, 4099):
    for w in (1, 3, 64):
        ids = [i for j in range(w) for batch in batches(LIMIT - n, n, w, j) for i in batch]
        assert sorted(ids) == list(range(LIMIT - n, LIMIT))

with tempfile.TemporaryDirectory() as name:
    path, witness = name + "/store", Path(name) / "witness"
    count = 257
    first = LIMIT - count
    with serve(path, mode="buffered") as (port, _), redis.Redis(port=port) as client:
        reject("durable", load_range, client, witness, first, count, 3)
        assert not witness.read_bytes()
        reject("empty", verify_range, client, witness, 1)
    witness = Path(name) / "completed"
    with serve(path, reactor=True) as (port, server), redis.Redis(port=port) as client:
        result = load_range(client, witness, first, count, 3)
        assert result["count"] == count and result["payload_bytes"] == 8192 * count
        try:
            load_range(client, witness, first, count, 3)
        except FileExistsError:
            pass
        else:
            raise AssertionError("replaced existing witness")
        server.kill()
        assert server.wait(10) == -9

    with serve(path, reactor=True) as (port, _), redis.Redis(port=port) as client:
        assert verify_range(client, witness, 4)["count"] == count
        seed = bytes.fromhex(json.loads(witness.read_text())["seed"])
        key = (LIMIT - 1).to_bytes(8, "little")
        value = hashlib.shake_256(seed + b"value" + key + (1).to_bytes(8, "little")).digest(8192)
        assert client.get(key) == value
        assert client.set(key, value, px=60000)
        reject("unexpected expiry", verify_range, client, witness, 4)
        assert client.set(key, value)
        damaged = Path(name) / "damaged"
        saved = json.loads(witness.read_text())
        damaged.write_text(json.dumps(dict(saved, first=first + 1)))
        reject("100B", verify_range, client, damaged, 1)
        damaged.write_text(json.dumps(dict(saved, seed="11" * 32)))
        reject("value mismatch", verify_range, client, damaged, 1)
        damaged.write_bytes(b"x" * 513)
        reject("oversize", verify_range, client, damaged, 1)
        assert client.set(key, value[:-1] + bytes([value[-1] ^ 1]))
        reject(f"value mismatch at ID {LIMIT - 1}", verify_range, client, witness, 3)
        reject("key count", load_range, client, Path(name) / "another", 0, count, 1)
        assert client.delete(key) == 1
        reject("key count", verify_range, client, witness, 1)

    with serve(name + "/short", keys=16, reactor=True) as (port, _), redis.Redis(port=port) as client:
        failed = Path(name) / "failed"
        try:
            load_range(client, failed, 0, 17, 1)
        except redis.ResponseError:
            assert client.dbsize() == 16 and not failed.read_bytes()
        else:
            raise AssertionError("accepted incomplete load")
    print("verified high IDs, 8 KiB payloads, recovery, corruption and refused load")

with tempfile.TemporaryDirectory() as name:
    path, witness = name + "/resume", Path(name) / "load.db"
    first = LIMIT - 213
    # Exercise a 64-bit checkpoint close to the end of the entire range.
    # This validates metadata only, without allocating a row per ID.
    cursor = Path(name) / "cursor.db"
    width = progress.MAX_STEP
    large = progress.Progress(0, LIMIT, width, bytes(range(32)), (LIMIT // width) * width)
    with progress.journal(cursor, create=True) as db:
        progress.save(db, large)
    with progress.journal(cursor, readonly=True) as db:
        assert progress.read(db) == large
    reject("progress", progress.Progress(0, LIMIT, width, large.seed, large.done - 1).digest)
    reject("progress", progress.Progress(0, LIMIT, width, large.seed, LIMIT + 1).digest)

    def key(i):
        return (first + i).to_bytes(8, "little")

    with serve(path, reactor=True) as (port, server), redis.Redis(port=port) as client:
        for step in (0, -1, 1048577):
            reject("progress", populate, client, witness, 1, (first, 213, step))
            assert not witness.exists() and client.dbsize() == 0
        result = subprocess.run([sys.executable, "-B", __file__, "--interrupt", str(port), witness],
                                timeout=25)
        assert result.returncode == -signal.SIGKILL and client.dbsize() == 97
        with progress.journal(witness, readonly=True) as db:
            state = progress.read(db)
        assert state.done == 65 and state.first == first
        reject("incomplete", verify_range, client, witness, 1)
        server.kill()
        assert server.wait(10) == -signal.SIGKILL

    with serve(name + "/blank", reactor=True) as (port, _), redis.Redis(port=port) as client:
        reject("key count", populate, client, witness, 2)
        assert client.dbsize() == 0
    with serve(name + "/relaxed", mode="periodic") as (port, _), redis.Redis(port=port) as client:
        reject("durable", populate, client, witness, 2)
        assert client.dbsize() == 0

    with serve(path, reactor=True) as (port, server), redis.Redis(port=port) as client:
        assert client.dbsize() == 97
        with progress.journal(witness) as db:
            progress.save(db, state)
            try:
                populate(client, witness, 2)
            except sqlite3.OperationalError as exc:
                assert "locked" in str(exc)
            else:
                raise AssertionError("two writers entered the same journal")
        with progress.journal(witness) as db:
            db.execute("UPDATE progress SET done = 0")
            db.commit()
        reject("checksum", populate, client, witness, 2)
        with progress.journal(witness) as db:
            progress.save(db, state)
        for i in (0, 64, 65, 96):
            original = client.get(key(i))
            assert original == payload(state.seed, first + i, 1)
            assert client.set(key(i), original, px=60000)
            reject("unexpected expiry", populate, client, witness, 3)
            assert client.dbsize() == 97 and client.get(key(i)) == original
            assert client.set(key(i), original[:-1] + bytes([original[-1] ^ 1]))
            reject("value mismatch", populate, client, witness, 3)
            assert client.dbsize() == 97 and client.get(key(i)) != original
            assert client.set(key(i), original)
        assert client.delete(key(2)) == 1
        reject("value mismatch", populate, client, witness, 4)
        assert client.get(key(2)) is None and client.dbsize() == 96
        assert client.set(key(2), payload(state.seed, first + 2, 1))
        assert client.set(key(130), payload(state.seed, first + 130, 1))
        reject("unexpected keys", populate, client, witness, 2)
        assert client.delete(key(130)) == 1
        # Simulate multiple workers leaving a noncontiguous tail.
        assert client.set(key(128), payload(state.seed, first + 128, 1))
        report = populate(client, witness, 4)
        assert (report["checkpointed_before"], report["reused"], report["written"]) == (65, 33, 115)
        assert client.dbsize() == 213
        reject("load complete", populate, client, witness, 1)
        server.kill()
        assert server.wait(10) == -signal.SIGKILL
    with serve(path, reactor=True) as (port, _), redis.Redis(port=port) as client:
        assert verify_range(client, witness, 3)["count"] == 213
        assert client.set(key(212), b"wrong")
        reject("value mismatch", verify_range, client, witness, 2)

    # A full frontier can remain after a crash before its cursor commit.
    with serve(name + "/edge", reactor=True) as (port, _), redis.Redis(port=port) as client:
        other = Path(name) / "edge.db"
        assert populate(client, other, 1, (first, 17, 17))["written"] == 17
        with progress.journal(other) as db:
            complete = progress.read(db)
            progress.save(db, progress.Progress(first, 17, 17, complete.seed))
        report = populate(client, other, 4)
        assert report["reused"] == 17 and report["written"] == 0
        assert verify_range(client, other, 1)["count"] == 17
    # A rejected mutation leaves the earlier complete chunk intact and
    # prevents verification even when later pipeline entries committed.
    with serve(name + "/limited", keys=20, reactor=True) as (port, _), redis.Redis(port=port) as client:
        limited = Path(name) / "limited.db"
        for new in ((first, 33, 16), None):
            try:
                populate(client, limited, 1, new)
            except redis.ResponseError:
                assert client.dbsize() == 20
            else:
                raise AssertionError("completed a refused load")
            reject("incomplete", verify_range, client, limited, 1)
            with progress.journal(limited, readonly=True) as db:
                assert progress.read(db).done == 16
    print("verified interrupted load, exclusive progress, reconciliation and restart")


# Check the compiled forecast against the actual loader, including the 24-key tail.
scan = json.loads((Path(__file__).resolve().parents[1] / "docs/results/insert-counts-live.json").read_text())
groups = [[0]*7 for _ in range(scan["owners"])]
for offset in range(0, scan["count"], scan["checkpoint_keys"]):
    length = min(scan["count"]-offset, scan["checkpoint_keys"])
    for worker in range(scan["workers"]):
        for slot, pairs in insert_groups(scan["first"]+offset, length, scan["workers"], worker,
                                         scan["owners"], bytearray(length)):
            groups[slot][len(pairs)-1] += 1
assert groups == scan["groups"]

# Independent hash and wire-size checks, including sparse resumed chunks.
for owners in (1, 2, 4, 17, 64):
    first, count = LIMIT - 4099, 4099
    present = bytearray(i % 11 == 0 for i in range(count))
    ids = []
    for worker in range(3):
        for slot, pairs in insert_groups(first, count, 3, worker, owners, present):
            assert 0 < len(pairs) <= 7
            frame = encode("MSETNX", *(arg for key, _ in pairs for arg in (key, bytes(8192))))
            assert len(frame) <= 65536
            for key, i in pairs:
                assert shard(key, owners) == slot and key == i.to_bytes(8, "little")
                ids.append(i)
    assert sorted(ids) == [first + i for i in range(count) if not present[i]]

with tempfile.TemporaryDirectory() as name:
    path, witness = name + "/grouped", Path(name) / "resume.db"
    first = LIMIT - 213
    with serve(path, reactor=True, ring=True, shards=2) as (port, server), redis.Redis(port=port) as client:
        result = subprocess.run([sys.executable, "-B", __file__, "--interrupt-nx", str(port), witness],
                                timeout=25)
        assert result.returncode == -signal.SIGKILL
        initial = client.dbsize()
        assert 65 < initial < 130
        with progress.journal(witness, readonly=True) as db:
            assert progress.read(db).done == 65
        server.kill()
        assert server.wait(10) == -signal.SIGKILL
    with serve(path, reactor=True, ring=True, shards=2) as (port, server), redis.Redis(port=port) as client:
        before = client.info()["commit_generations"]
        routes = histogram(first, 213)
        report = populate(client, witness, 3, msetnx=True, routes=routes)
        assert report["routing"]["observed_keys"] == plan(routes["bins"], 2)["counts"]
        assert report["reused"] == initial - 65 and report["written"] == 213 - initial
        groups = report["msetnx_by_owner"]
        assert len(groups) == 2 and 0 < sum(groups) < report["written"] <= 7 * sum(groups)
        assert client.info()["commit_generations"] == before + sum(groups)
        server.kill()
        assert server.wait(10) == -signal.SIGKILL
    with serve(path, reactor=True, ring=True, shards=2) as (port, _), redis.Redis(port=port) as client:
        assert verify_range(client, witness, 2, routes=routes)["routing"] == report["routing"]

    with serve(name + "/conflict", reactor=True, ring=True) as (port, _), redis.Redis(port=port) as client:
        # A conflicting final key must not insert any of its six siblings.
        k = (first + 6).to_bytes(8, "little")
        assert client.set(k, b"prior")
        reject("MSETNX conflict", grouped_insert, client, first, 7, b"s" * 32, 1, None, [0])
        assert client.dbsize() == 1 and client.get(k) == b"prior"
    class LostReplies(redis.Redis):
        pipelines = 0

        def pipeline(self, *args, **kwargs):
            pipe = super().pipeline(*args, **kwargs)
            execute = pipe.execute

            def drop():
                result = execute()
                self.pipelines += 1
                if self.pipelines == 7:
                    raise redis.TimeoutError("private command arguments")
                return result

            pipe.execute = drop
            return pipe

    timed = Path(name)/"lost.db"
    with serve(name + "/lost", reactor=True, ring=True) as (port, server), LostReplies(port=port) as client:
        try:
            populate(client, timed, 1, (first, 213, 65), msetnx=True)
        except ValueError as exc:
            prefix = "unconfirmed MSETNX pipeline "
            assert str(exc).startswith(prefix) and "private command" not in str(exc)
            report = json.loads(str(exc)[len(prefix):])
            assert report.pop("elapsed_ns") > 0
            assert report == dict(worker=0, chunk_first=first+65, chunk_count=65, confirmed_by_worker=14,
                                  error="TimeoutError", groups=[
                                      dict(owner=0, ids=list(range(first+79, first+86))),
                                      dict(owner=0, ids=list(range(first+86, first+93)))])
        else:
            raise AssertionError("timed-out write was accepted")
        with progress.journal(timed, readonly=True) as db:
            assert progress.read(db).done == 65
        assert client.dbsize() == 93 and client.pipelines == 7
        server.kill()
        assert server.wait(10) == -signal.SIGKILL
    with serve(name + "/lost", reactor=True, ring=True) as (port, _), redis.Redis(port=port) as client:
        result = populate(client, timed, 2, msetnx=True)
        assert result["reused"] == 28 and result["written"] == 120
        assert verify_range(client, timed, 2)["count"] == 213
    print("verified conditional owner batches, lost replies, interruption, resume, conflict and recovery")

# A timed SET can lose its reply while the store has either version.
# The diagnostic is observational and never repairs or retries it.
with tempfile.TemporaryDirectory() as name:
    state = progress.Progress(LIMIT - 20, 20, 20, b"t" * 32, 20)
    binary = state.first.to_bytes(8, "little")
    err = (b"latency: benchmark request failed, incomplete results, lane=1 seq=14 SET TCP receive timeout "
           b"no_progress_ns=5000000010 max_poll_gap_ns=4000 unsent_bytes=0 expected_bytes_left=5 "
           b"live_id=99999999980 owner=0 dispatch_ns=80300")
    args = state, 1, 300
    request = uncertain_set.identify(err + b"\nprivate driver text", *args)
    assert request["previous_version"] == 141 and request["slot"] == 280
    assert "private" not in json.dumps(request)
    assert uncertain_set.identify(err.replace(b" SET ", b" GET "), *args) is None
    reject("timeout ID", uncertain_set.identify, err.replace(b"99999999980", b"99999999981"), *args)
    reject("timeout owner", uncertain_set.identify, err.replace(b"owner=0", b"owner=1"), *args)
    reject("timed mutation", uncertain_set.identify, err.replace(b"seq=14", b"seq=15"), *args)
    reject("polling timeout", uncertain_set.identify, err.replace(b"unsent_bytes=0", b"unsent_bytes=1"), *args)
    # On a 26-position lane, the 51st SET returns to position 24.
    # Socket 481 owns it even though the 25 groups divide the lane unevenly.
    wide = progress.Progress(LIMIT - 520, 520, 520, b"t" * 32, 520)
    seq = 16*20 + 14
    key = wide.first + (24*1000003 % 26)*20
    timed = err.replace(b"lane=1 seq=14", f"lane=481 seq={seq}".encode()).replace(b"99999999980", str(key).encode())
    split = wide, 1, (seq+1)*20, 500
    record = uncertain_set.identify(timed, *split)
    assert record["slot"] == seq*20 and record["previous_version"] == 160*20+1
    reject("timeout socket", uncertain_set.identify, timed.replace(b"lane=481", b"lane=1"), *split)
    reject("timed mutation", uncertain_set.identify, timed.replace(b"lane=481", b"lane=501"), *split)
    expired = uncertain_set.identify(err.replace(b"seq=14", b"seq=0"), *args)
    path = name + "/timed"
    with serve(path, reactor=True, ring=True) as (port, server), redis.Redis(port=port) as client:
        assert uncertain_set.observe(client, state, expired, 100) == "absent_after_ttl"
        assert uncertain_set.observe(client, state, request, 100) == "unexpected"
        assert client.set(binary, payload(state.seed, state.first, 142))
        assert uncertain_set.observe(client, state, request, 100) == "previous"
        assert client.set(binary, payload(state.seed, state.first, 282))
        server.kill()
        assert server.wait(10) == -signal.SIGKILL
    with serve(path, reactor=True, ring=True) as (port, _), redis.Redis(port=port) as client:
        assert uncertain_set.observe(client, state, request, 100) == "attempted"
        assert client.set(binary, b"damaged")
        assert uncertain_set.observe(client, state, request, 100) == "unexpected"
        assert client.get(binary) == b"damaged"
    print("verified uncertain SET inspection after timeout without replay")

with tempfile.TemporaryDirectory() as name:
    routes = histogram(0, 257)
    witness = Path(name) / "routes.db"
    for keys, pages, reason in [(129, 540, "133 keys"), (133, 539, "540 pages"),
                                (133, 540, "routing range")]:
        with serve(f"{name}/fail-{keys}-{pages}", reactor=True, shards=2, ring=True,
                   keys=keys, pages=pages) as (port, _), redis.Redis(port=port) as client:
            start = 1 if reason == "routing range" else 0
            before = client.info()["commit_generations"]
            try:
                populate(client, witness, 2, (start, 257, 65), routes=routes)
            except ValueError as exc:
                assert reason in str(exc), exc
            else:
                raise AssertionError("incorrect route accepted")
            assert not witness.exists() and client.dbsize() == 0
            assert client.info()["commit_generations"] == before
    for shards in (1, 2):
        size = plan(routes["bins"], shards)
        opts = dict(reactor=True, ring=True, shards=shards, keys=size["peak"], pages=size["pages"])
        path = f"{name}/exact-{shards}"
        witness = Path(name) / f"exact-{shards}.db"
        with serve(path, **opts) as (port, server), redis.Redis(port=port) as client:
            result = populate(client, witness, 2, (0, 257, 65), routes=routes)
            assert result["routing"]["observed_keys"] == size["counts"]
            server.kill()
            assert server.wait(10) == -signal.SIGKILL
        with serve(path, **opts) as (port, _), redis.Redis(port=port) as client:
            assert verify_range(client, witness, 2, routes=routes)["routing"] == result["routing"]
    print("verified exact circular geometry and rejected wrong range, mean limit and short slice")

    # Mixed-size trial recovery uses MGET followed by one PTTL per key.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
    from cycle_trial import verify_versions
    from cycle_ledger import key as mixed_key, value as mixed_value, expires
    versions = list(range(1, 401))
    with serve(name + "/mixed", shards=4, reactor=True, ring=True) as (port, _), redis.Redis(port=port) as client:
        for i, v in enumerate(versions):
            if not expires(v):
                assert client.set(mixed_key(i), mixed_value(i, v))
        assert sum(verify_versions(client, versions, True)) == len(versions)
        reject("recovery value", verify_versions, client, versions, False)
        assert client.set(b"outside-mixed", b"unexpected")

        def immediate_scan():
            verify_versions(client, versions, True, expiry_wait_ms=0)

        reject("unexpected final key count", immediate_scan)
        assert client.delete(b"outside-mixed") == 1
        immediate_scan()
        assert client.set(mixed_key(399), mixed_value(399, 400), px=60000)
        reject("unexpected expiry", verify_versions, client, versions, True)
    print("verified four-owner mixed data and rejected extra keys and live TTL on persistent bytes")
