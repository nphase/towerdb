# SPDX-License-Identifier: BUSL-1.1
"""Expiry bursts at a full key limit on the isolated SPDK RAM namespace."""
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import redis

from spdk_group import serve, shard, connect, env

KEYS, FIXED, NSEC = 16384, 12000, 10**9
SUFFIX = bytes(range(248))


def key(i):
    return i.to_bytes(8, "little") + SUFFIX


def value(i):
    return i.to_bytes(8, "little") + b"x" * 8184


def sleep_until(t):
    time.sleep(max(0, t - time.monotonic_ns()) / NSEC)


def ids_for_owners(n, limit):
    # The load generator reads and overwrites just the first FIXED IDs.
    fixed, mutable = [[] for _ in range(n)], [[] for _ in range(n)]
    for i in range(FIXED):
        fixed[shard(key(i), n)].append(i)
    i = FIXED
    while any(len(f) + len(m) < limit + 1080 for f, m in zip(fixed, mutable)):
        k = shard(key(i), n)
        mutable[k].append(i)
        i += 1
    return fixed, mutable


def put(peer, ids):
    for start in range(0, len(ids), 32):
        batch = ids[start:start+32]
        with peer.pipeline(transaction=False) as pipe:
            for i in batch:
                pipe.set(key(i), value(i))
            assert pipe.execute() == [True] * len(batch)


def attempt(peer, batches, target):
    # Interleave owners so a busy owner does not have to wait for every
    # other owner's requests. The first attempt is independent of INFO.
    order = [(j, batch[k]) for k in range(max(map(len, batches)))
             for j, batch in enumerate(batches) if k < len(batch)]
    pending = [[] for _ in batches]
    stamps = []
    for pos in range(0, len(order), 32):
        group = order[pos:pos+32]
        with peer.pipeline(transaction=False) as pipe:
            for _, i in group:
                pipe.set(key(i), value(i))
            if not pos:
                sleep_until(target + 100_000_000)
            start = time.monotonic_ns() - target
            replies = pipe.execute(raise_on_error=False)
            end = time.monotonic_ns() - target
            assert len(replies) == len(group)
            refused = 0
            for (j, i), reply in zip(group, replies):
                if reply is not True:
                    assert isinstance(reply, redis.ResponseError) and str(reply).endswith(
                        "storage capacity reached"), (i, reply)
                    pending[j].append(i)
                    refused += 1
            stamps.append((start, end, refused))
    return pending, stamps


def check_all(peer, live, gone):
    assert peer.dbsize() == KEYS
    for groups, present in ((live, True), (gone, False)):
        for part in groups:
            for i in range(0, len(part), 32):
                batch = part[i:i+32]
                assert peer.mget([key(k) for k in batch]) == [
                    value(k) if present else None for k in batch]


def run(directory):
    series, runtime, owners, budget, rep = directory.name.split("-")
    assert series in ("expiry", "expiry100", "expiryio", "expirywait")
    scheduled = series != "expiry"
    asynchronous = series == "expiryio"
    n, budget = int(owners), int(budget)
    limit = KEYS // n
    assert runtime in ("seastar", "native") and n in (1, 4)
    affinity = os.sched_getaffinity(0)
    assert affinity >= {1, 2, 4, 6, 8, 9, 10, 11}
    fixed, mutable = ids_for_owners(n, limit)
    live = [f + m[:limit-len(f)] for f, m in zip(fixed, mutable)]
    fresh = [m[limit-len(f):] for f, m in zip(fixed, mutable)]
    gone = [[] for _ in range(n)]
    opts = ["--ring", "--ring-start-pct", "94", "--work-budgets", "--group-sets", "8",
            "--async-reclaim", "--coalesce-reclaim", "--async-probes",
            "--resume-gets", "queued", "--pace-groups"]
    if n > 1:
        opts += ["--adaptive-wake", "--poll-us", "250"]
    if budget:
        opts += ["--expiry-budget", str(budget)]
    if asynchronous:
        opts += ["--async-expiry"]
    result = dict(case=directory.name, owners=n, budget=budget, limit=limit,
                  runtime=runtime, fixed=list(map(len, fixed)), turns=[])
    with serve(n, "--initialize", *opts, limit=limit, seastar=runtime == "seastar") as (p, peer), \
            closing(connect()) as probe:
        os.sched_setaffinity(0, {9})
        initial = peer.info()
        assert initial["keys"] == 0 and initial["expiry_budget"] == budget
        assert initial["durability"] == "durable"
        assert initial["async_expiry"] == int(asynchronous)
        if series in ("expiryio", "expirywait"):
            result["async_expiry"] = initial["async_expiry"]
        if n > 1:
            assert initial["nvme_namespace_pages"] == 57344
        put(peer, [k for part in live for k in part])
        assert peer.dbsize() == KEYS

        def retained(meta, counts):
            sizes = [meta[f"reactor_{i}_keys"] for i in range(n)] if n > 1 else [meta["keys"]]
            result = [c + size - limit for size, c in zip(sizes, counts)]
            assert all(0 <= k <= c for k, c in zip(result, counts)), (result, counts)
            return result

        def turn(name, counts):
            before = peer.info()
            accepted = [0] * n
            assert before["keys"] == KEYS
            victims, replacements = [], []
            for j, count in enumerate(counts):
                first = len(fixed[j])
                part = live[j][first:first+count]
                assert len(part) == count
                victims.extend(part)
                gone[j].extend(part)
                del live[j][first:first+count]
                replacements.append(fresh[j][:count])
                del fresh[j][:count]
            assert len(victims) == 360
            # Bracket the deadline with the request and its ACK. Each batch
            # gets a relative TTL rounded up from the same monotonic target.
            target = time.monotonic_ns() + 500_000_000
            latest = target
            for i in range(0, len(victims), 8):
                with peer.pipeline(transaction=False) as pipe:
                    ttl = (target - time.monotonic_ns() + 999999) // 10**6
                    assert ttl > 0
                    for k in victims[i:i+8]:
                        pipe.pexpire(key(k), ttl)
                    assert pipe.execute() == [True] * 8
                    latest = max(latest, time.monotonic_ns() + ttl * 10**6)
            assert time.monotonic_ns() < target
            sleep_until(latest + 2_000_000)
            meta = peer.info()
            at_first = time.monotonic_ns() - target
            first = retained(meta, counts)
            # Sample INFO during the GET stream. Keep each miss latency
            # separate from the monitoring requests and socket preparation.
            released = [None] * n
            history = []
            def sample(m):
                elapsed = time.monotonic_ns() - target
                left = retained(m, [c-a for c, a in zip(counts, accepted)])
                assert elapsed < 15 * NSEC, (name, left)
                if history:
                    assert all(a <= b for a, b in zip(left, history[-1][1]))
                if not history or left != history[-1][1]:
                    history.append((elapsed, left))
                for j, value_left in enumerate(left):
                    if not value_left and released[j] is None:
                        released[j] = elapsed
            sample(meta)
            misses = []
            for j, k in enumerate(victims):
                data = key(k)
                start = time.monotonic_ns()
                assert probe("GET", data) is None
                misses.append(time.monotonic_ns() - start)
                if j % 16 == 15 and None in released:
                    sample(peer.info())
            extra = {}
            retry = replacements
            if scheduled:
                retry, batches = attempt(peer, replacements, target)
                refused = list(map(len, retry))
                accepted = [c-r for c, r in zip(counts, refused)]
                sample(peer.info())
                extra.update(attempts=batches, refused=refused)
                print(name, "attempt_ms", batches[0][0]/1e6, batches[-1][1]/1e6,
                      "refused", refused, flush=True)
            while None in released:
                sample(peer.info())
                if None in released:
                    time.sleep(.002)
            after = peer.info()
            assert after["keys"] == KEYS - len(victims) + sum(accepted)
            if scheduled:
                fields = (["key_limit_refusals"] if n == 1 else
                          [f"reactor_{i}_key_limit_refusals" for i in range(n)])
                extra["owner_refusals"] = [after[k] - before[k] for k in fields]
                assert extra["owner_refusals"] == refused
                assert after["storage_refusals"] - before["storage_refusals"] == sum(refused)
            for j, batch in enumerate(retry):
                put(peer, batch)
                live[j].extend(replacements[j])
            assert peer.dbsize() == KEYS
            finish = time.monotonic_ns()
            changes = {k: after[k] - before[k] for k in ("checkpoints", "pages_read", "pages_written")}
            counters = (["reactor_expiry_interleaves"] if n == 1 else
                        [f"reactor_{i}_expiry_interleaves" for i in range(n)])
            changes["interleaves"] = sum(after[k] - before[k] for k in counters) if budget else 0
            if asynchronous:
                prefixes = ["reactor_"] if n == 1 else [f"reactor_{i}_" for i in range(n)]
                for k in ("expiry_reads", "expiry_commits", "gets_during_expiry_reads",
                          "gets_during_expiry_commit"):
                    changes[k] = [after[p+k] - before[p+k] for p in prefixes]
            result["turns"].append(dict(name=name, counts=counts, first=first, first_ns=at_first,
                                        latest_ns=latest-target, released_ns=released,
                                        target_ns=target, finish_ns=finish, history=history,
                                        miss_ns=misses, **extra, **changes))
            print(name, "retained", first, "last_ms", max(released)/1e6,
                  "miss_p99_us", sorted(misses)[356]/1e3, changes, flush=True)

        skew = [256, 64, 32, 8] if n == 4 else [360]
        turn("quiet", skew)
        baseline = peer.info()["logical_bytes"]
        cmd = ["taskset", "-c", "10,11", "./latency", "--capacity", "--windows-local",
               "--poll-workers", "2", "--auth", "6380", "16", "16000", "12", str(FIXED), "8192"]
        with (directory / "client").open("x") as log, subprocess.Popen(cmd, stdout=log, env=env) as load:
            try:
                # The client announces the absolute origin after its workers
                # finish. Validate both loaded turns against that timestamp.
                deadline = time.monotonic() + 15
                while peer.info()["logical_bytes"] - baseline < FIXED * (20 + 256 + 8192):
                    assert load.poll() is None and time.monotonic() < deadline
                    time.sleep(.01)
                warm = time.monotonic_ns() + NSEC
                sleep_until(warm)
                turn("even", [360//n] * n)
                sleep_until(warm + 4*NSEC)
                turn("skew", skew[::-1])
                assert load.poll() is None and load.wait(16) == 0
            finally:
                if load.poll() is None:
                    load.kill()
        final = peer.info()
        assert final["rejected_commands"] == 0
        assert final["storage_refusals"] == sum(sum(t.get("refused", [])) for t in result["turns"])
        assert final["keys"] == KEYS and not final["cache_mib"]
        result["final"] = {k: final[k] for k in ("keys", "checkpoints", "storage_refusals",
                           "rejected_commands", "logical_bytes", "pages_read", "pages_written")}
        if asynchronous:
            prefixes = ["reactor_"] if n == 1 else [f"reactor_{i}_" for i in range(n)]
            for k in ("expiry_reads", "expiry_commits", "gets_during_expiry_reads",
                      "gets_during_expiry_commit"):
                result["final"][k] = [final[p+k] for p in prefixes]
        p.kill()
        assert p.wait(12) == -signal.SIGKILL
    # Native restart also checks that Seastar leaves the same durable format.
    os.sched_setaffinity(0, affinity)
    with serve(n, "--ring", limit=limit) as (_, reopened):
        check_all(reopened, live, gone)
    result.update(recovered=sum(map(len, live)), absent=sum(map(len, gone)))
    (directory / "result").write_text(json.dumps(result) + "\n")
    print(directory.name, "recovered", result["recovered"], result["absent"], flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
