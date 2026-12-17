# SPDX-License-Identifier: BUSL-1.1
"""Use the routing histogram to predict refusals on a disposable four-owner target."""
import signal
import subprocess
import time

import redis

from dense_recovery import payload
from network_trial import process, wait_port
from route_capacity import parse, plan
from spdk_group import serve, shard, env, TRANSPORT


def key(i):
    return i.to_bytes(8, "little")


def run(root, snapshot, stats, slack, async_expiry=False):
    n, count = 4, 4608
    row = parse(subprocess.check_output(["./route_counts", "0", str(count), "3"]))
    sizing = plan(row["bins"], n, 94)
    limit = sizing["peak"] + slack
    parts = [[i for i in range(count) if shard(key(i), n) == owner] for owner in range(n)]
    assert list(map(len, parts)) == sizing["counts"] == [1132, 1131, 1212, 1133]
    assert sizing["overflow"] == 60 and sizing["pages"] <= 4096
    options = ["--ring", "--ring-start-pct", "94", "--work-budgets", "--adaptive-wake",
               "--group-sets", "8", "--async-reclaim", "--coalesce-reclaim", "--async-probes",
               "--resume-gets", "queued", "--pace-groups"]
    if async_expiry:
        options += ["--expiry-budget", "8", "--async-expiry"]
    versions = {i: 0 for i in range(count)}

    def write(client, version, ids):
        for start in range(0, len(ids), 64):
            batch = ids[start:start+64]
            with client.pipeline(transaction=False) as pipe:
                for i in batch:
                    pipe.set(key(i), payload(i, version))
                statuses = pipe.execute(raise_on_error=False)
            assert len(statuses) == len(batch)
            for i, status in zip(batch, statuses):
                if status is True:
                    versions[i] = version
                else:
                    assert (version in (1, 6) and isinstance(status, redis.ResponseError) and
                            str(status).endswith("storage capacity reached")), (i, version, status)

    def verify(client):
        expected = sum(bool(v) for v in versions.values())
        observed = client.dbsize()
        assert observed == expected, (expected, observed, client.info())
        for part in parts:
            for start in range(0, len(part), 32):
                batch = part[start:start+32]
                assert client.mget([key(i) for i in batch]) == [
                    payload(i, versions[i]) if versions[i] else None for i in batch]

    with serve(n, "--initialize", *options, limit=sizing["mean_limit"]) as (p, client):
        assert client.info()["nvme_shard_pages"] == 4096
        write(client, 1, list(range(count)))
        for part in parts:
            assert [versions[i] for i in part] == [int(j < sizing["mean_limit"]) for j in range(len(part))]
        meta = client.info()
        assert meta["storage_refusals"] == meta["key_limit_refusals"] == sizing["overflow"]
        p.kill()
        assert p.wait(12) == -signal.SIGKILL

    with serve(n, *options, limit=limit) as (p, client):
        verify(client)
        write(client, 2, [i for i, v in versions.items() if not v])
        verify(client)
        for version in (3, 4, 5):
            write(client, version, list(range(count)))
        # Retire 128 keys per owner. Keep them in the read set as expected
        # misses and route the same number of replacement IDs to each owner.
        victims = []
        for part in parts:
            for i in part[:64]:
                assert client.delete(key(i)) == 1
            for i in part[64:128]:
                assert client.pexpire(key(i), 1)
            victims.extend(part[:128])
        time.sleep(.02)
        for i in victims:
            assert client.get(key(i)) is None
            versions[i] = 0
        replacements = []
        i = count
        while len(replacements) < len(victims):
            owner = shard(key(i), n)
            if len(parts[owner]) < sizing["counts"][owner] + 128:
                parts[owner].append(i)
                replacements.append(i)
                versions[i] = 0
            i += 1
        # A miss on GET does not guarantee that the sweep has released
        # the index slot. Measure the backlog before submitting new IDs.
        meta = client.info()
        assert not meta["storage_refusals"]
        retained = [meta[f"reactor_{i}_keys"] - size + 128
                    for i, size in enumerate(sizing["counts"])]
        assert all(0 <= k <= 64 for k in retained), retained
        write(client, 6, replacements)
        missing = [i for i in replacements if not versions[i]]
        refused = [sum(shard(key(i), n) == owner for i in missing) for owner in range(n)]
        print(f"CHURN limit={limit} retained={retained} refused={refused}", flush=True)
        for size, lag, failed in zip(sizing["counts"], retained, refused):
            assert failed <= max(0, size + lag - limit)
        deadline = time.monotonic() + 10
        while client.dbsize() != count - len(missing):
            assert time.monotonic() < deadline, "expired positions did not drain"
            time.sleep(.01)
        verify(client)
        write(client, 7, missing)
        verify(client)
        meta = client.info()
        details = ""
        if async_expiry:
            assert meta["async_expiry"] == 1 and meta["expiry_budget"] == 8
            reads = sum(meta[f"reactor_{i}_expiry_reads"] for i in range(n))
            commits = sum(meta[f"reactor_{i}_expiry_commits"] for i in range(n))
            assert 0 < commits <= min(reads, 256)
            details = f" async_expiry=1 expiry_reads={reads} expiry_commits={commits}"
        assert meta["checkpoints"] and meta["storage_refusals"] == meta["key_limit_refusals"] == len(missing)
        assert [meta[f"reactor_{i}_key_limit_refusals"] for i in range(n)] == refused
        assert [meta[f"reactor_{i}_keys"] for i in range(n)] == sizing["counts"]
        p.kill()
        assert p.wait(12) == -signal.SIGKILL

    before = stats()
    snapshot("backup-tcp", TRANSPORT, root/"saved", limit=limit)
    after = stats()
    assert after[0] > before[0] and after[1:] == before[1:]
    snapshot("restore", root/"saved", root/"restored", limit=limit)
    with serve(n, "--ring", limit=limit) as (_, client):
        assert client.info()["async_expiry"] == 0
        verify(client)
    cmd = ["./towerd", "--file", root/"restored/data/db", "--pages", "4096",
           "--keys", str(limit), "--shards", str(n), "--reactor", "--ring"]
    with process(cmd, env=env, stdout=subprocess.DEVNULL) as p:
        wait_port("127.0.0.1", 6380, 10, p)
        with redis.Redis(host="127.0.0.1", port=6380, password=env["TOWER_PASSWORD"],
                         socket_timeout=12) as client:
            verify(client)
    print(f"ROUTING keys={count} mean_limit={sizing['mean_limit']} refused={sizing['overflow']} "
          f"limit={limit} replacement_refusals={len(missing)} cleanings={meta['checkpoints']} "
          f"replaced={len(replacements)} checked={len(versions)} restored={len(versions)} "
          f"page_refusals=0 export_writes=0 export_unmaps=0{details}", flush=True)
