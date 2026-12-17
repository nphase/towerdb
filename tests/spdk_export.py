# SPDX-License-Identifier: BUSL-1.1
"""Export a killed SPDK test server to new files. Run only on stall.sh's disposable target."""
from contextlib import closing
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

import redis

from spdk_group import serve, shard, env, TRANSPORT
from network_trial import process, wait_port

n = int(sys.argv[1])
mode = sys.argv[2] if len(sys.argv) > 2 else None
fast = bool(mode and mode.startswith("skip-"))
capacity = 8192 // n
keys = [i.to_bytes(2, "little") + bytes(range(254)) for i in range(512)]
groups = [[k for k in keys if shard(k, n) == owner] for owner in range(n)]


def stats():
    counters = json.loads(subprocess.check_output(
        ["rpc.py", "bdev_get_iostat", "-b", "scratch"], timeout=10))["bdevs"][0]
    assert counters["name"] == "scratch"
    return [counters[k] for k in ("bytes_read", "bytes_written", "bytes_unmapped")]


def snapshot(operation, source, out, width=n, error=None, limit=capacity):
    cmd = ["python3", "-B", "/src/tools/snapshot.py", operation, source, out,
           "--towerctl", "./towerctl", "--keys", str(limit), "--shards", str(width)]
    manifest = out / "data/manifest.json"
    existing = manifest.read_bytes() if manifest.exists() else None
    p = subprocess.run(cmd, capture_output=True, timeout=60, text=True)
    if error is None:
        assert p.returncode == 0 and f"verified {n} shards" in p.stdout, p.stderr
    else:
        assert p.returncode and error in p.stderr, (p.returncode, p.stderr)
        if existing is None:
            assert not (out / "data").exists()
        else:
            assert manifest.read_bytes() == existing


def value(k, version):
    return k[:2] + bytes([version]) * 8190


def verify(c):
    assert c.dbsize() == len(keys) - n
    for group in groups:
        for i in range(0, len(group), 32):
            part = group[i:i+32]
            assert c.mget(part) == [None if k == group[0] else value(k, 6) for k in part]
        # Absolute expiry should be preserved without refreshing the TTL.
        assert abs(c.pttl(group[1]) + int(1000*time.time()) - deadlines[group[1]]) < 1500


def witness(root):
    # The timed load generator reuses each key's payload. Change every version
    # here so recovery of an older, internally valid record is observable.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
    import powercheck

    slots = 2304 if n == 1 else 2048
    ledger = root / "witness.db"
    # Sequential rewrites otherwise leave only obsolete data at the head
    # when cleaning starts. Verify the relocated prefix independently.
    cold = 512 if mode == "fuse" else 0
    prefix_seed = b"TowerDB relocation recovery test"
    prefix_data = [(powercheck.key(prefix_seed, i), powercheck.value(prefix_seed, i, 1))
                   for i in range(cold)]
    total = slots + cold
    # Three complete versions fill both sides of the circular log, including
    # layouts with four independently wrapped slices on this 64 MiB fixture.
    layout = ["--ring"] if mode in ("ring", "flow", "fuse") else []
    versions = 3 if layout else 2
    options = layout.copy() or ["--async-checkpoint", "--defer-mirrors", "--checkpoint-step-pct", "10"]
    if mode in ("flow", "fuse"):
        options.append("--async-reclaim")
        if mode == "fuse":
            options.append("--coalesce-reclaim")
    if mode == "appends":
        options.append("--async-appends")
    with serve(n, "--initialize", "--work-budgets", "--async-probes", *options) as (p, client):
        send = client.set

        # Let the independent ledger enforce its empty-target check before
        # inserting the fixed prefix alongside the first versioned SET.
        first_write = True

        def paced(k, v):
            nonlocal first_write
            if first_write:
                first_write = False
                for key, payload in prefix_data:
                    assert send(key, payload)
            time.sleep(.001)
            return send(k, v)

        client.set = paced
        powercheck.write(client, ledger, slots, versions * slots)
        meta = client.info()
        p.kill()
        assert p.wait(12) == -signal.SIGKILL

    with closing(powercheck.ledger(ledger, False)) as db:
        seed, = db.execute("SELECT seed FROM run").fetchone()
        assert db.execute("SELECT COUNT(*), SUM(ack) FROM events").fetchone() == (versions * slots, versions * slots)
    live_prefix = [0] * n
    for key, _ in prefix_data:
        live_prefix[shard(key, n)] += 1
    population = [0] * n
    cleanings = 0
    for i in range(slots):
        population[shard(powercheck.key(seed, i), n)] += 1
    for i, count in enumerate(population):
        prefix = f"reactor_{i}_" if n > 1 else ""
        assert meta[prefix + "keys"] == count + live_prefix[i]
        assert meta[prefix + "async_commits"] == versions * count + live_prefix[i]
        assert meta[prefix + "probe_reads"] == (versions - 1) * count
        if mode == "appends":
            assert meta[prefix + "append_extents"] > 0
        if mode in ("flow", "fuse"):
            assert meta[prefix + "ring_async_commits"] > 0
            cleanings += meta[prefix + "ring_async_commits"]
            if mode == "fuse":
                assert meta["coalesce_reclaim"] == 1
                extents, writes = (meta[prefix + "ring_async_" + k] for k in ("extents", "writes"))
                assert 0 < writes < extents <= 4 * writes and extents >= live_prefix[i], (
                    i, live_prefix[i], writes, extents)
                print(f"FUSE_OWNER owners={n} owner={i} extents={extents} writes={writes}", flush=True)
    assert meta["async_appends"] == int(mode == "appends")
    if mode in ("flow", "fuse"):
        assert meta["async_reclaim"] == 1 and cleanings == meta["checkpoints"]
    if layout:
        assert meta["ring"] == 1
        if n == 1:
            assert meta["ring_wraps"] >= 1 and meta["ring_skipped_pages"] > 0
    assert meta["keys"] == total and meta["checkpoints"] >= n
    assert meta["commit_generations"] == n + versions * slots + cold + meta["checkpoints"]
    assert meta["rejected_commands"] == meta["storage_refusals"] == 0

    before = stats()
    snapshot("backup-tcp", TRANSPORT, root/"saved")
    after = stats()
    assert after[0] > before[0] and after[1:] == before[1:], (before, after)

    def check_recovery(c):
        assert c.info()["commit_generations"] >= meta["commit_generations"]
        assert c.dbsize() == total
        for key, payload in prefix_data:
            assert c.get(key) == payload
        powercheck.verify(c, ledger)

    if layout and n == 1:
        from runtime_trial import serve as runtime
        with runtime("seastar", env, False, options, stdout=subprocess.DEVNULL) as (_, client):
            if mode in ("flow", "fuse"):
                initial = client.info()["ring_async_commits"]
                assert client.execute_command("TOWER.CHECKPOINT") == b"QUEUED"
            check_recovery(client)
            if mode in ("flow", "fuse"):
                commits = client.info()["ring_async_commits"] - initial
                assert commits > 0
                if mode == "fuse":
                    assert client.info()["coalesce_reclaim"] == 1
                print(f"{mode.upper()}_SEASTAR gc_commits={commits} checked={total}", flush=True)
            assert client.set(b"seastar-marker", b"from-seastar")
    with serve(n, *(options if layout else [])) as (_, client):
        if layout and n == 1:
            assert client.get(b"seastar-marker") == b"from-seastar"
            assert client.delete(b"seastar-marker") == 1
            print(f"RING_SEASTAR checked={total} native_marker_verified=1", flush=True)
        check_recovery(client)
    snapshot("restore", root/"saved", root/"restored")
    cmd = ["./towerd", "--file", root/"restored/data/db", "--pages", str(16384 // n),
           "--keys", str(capacity), "--shards", str(n), "--reactor", *layout]
    for first in (True, False):
        with process(cmd, env=env, stdout=subprocess.DEVNULL) as server:
            wait_port("127.0.0.1", 6380, 10, server)
            with redis.Redis(host="127.0.0.1", port=6380, password=env["TOWER_PASSWORD"],
                             socket_timeout=12) as client:
                check_recovery(client)
                if first:
                    # Roll back one slot on the disposable copy only. Its CRC
                    # and key are still valid, but the witness must reject it.
                    k = powercheck.key(seed, 0)
                    assert client.set(k, powercheck.value(seed, 0, 1))
                    try:
                        powercheck.verify(client, ledger)
                    except ValueError as exc:
                        assert str(exc).startswith("recovery mismatch slot=0 "), exc
                    else:
                        raise AssertionError("accepted stale version")
                    assert client.set(k, powercheck.value(seed, 0, (versions - 1) * slots + 1))
    label = "APPEND_WITNESS" if mode == "appends" else "WITNESS"
    if layout:
        label = mode.upper() + "_WITNESS"
    counter = "gc_commits" if layout else "switches"
    largest = max(a+b for a, b in zip(population, live_prefix))
    print(f"{label} owners={n} keys={total} largest_owner={largest} "
          f"acked={versions*slots+cold} probes={(versions-1)*slots} {counter}={meta['checkpoints']} "
          "refusals=0 export_writes=0 export_unmaps=0 stale_rejected=1 checked_passes=3", flush=True)


if mode in ("routing", "routing-spare", "routing-async", "routing-async-spare"):
    from route_recovery import run
    assert n == 4
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), snapshot, stats, 64 if mode.endswith("-spare") else 0,
            async_expiry=mode.startswith("routing-async"))
    sys.exit(0)


if mode and mode.startswith("queue-"):
    from dense_recovery import run
    _, runtime, policy, *extra = mode.split("-")
    assert extra in ([], ["paced"], ["paced", "90"], ["paced", "94"])
    assert policy in ("clean", "commit", "queued") and (runtime, n) in (
        ("native", 4), ("native", 1), ("seastar", 1))
    device, = json.loads(subprocess.check_output(["rpc.py", "bdev_get_bdevs", "-b", "scratch"],
                                                 timeout=10))
    assert device["block_size"] == 4096 and device["num_blocks"] == 16384
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), policy, snapshot, stats, n=n, seastar=runtime == "seastar",
            pace_groups=bool(extra), trigger=int(extra[1]) if len(extra) == 2 else None)
    sys.exit(0)


if mode in ("dense-banks", "dense-ring", "dense-paced"):
    from dense_recovery import run
    assert n == 4
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), mode.removeprefix("dense-"), snapshot, stats)
    sys.exit(0)


if mode in ("witness", "appends", "ring", "flow", "fuse"):
    with tempfile.TemporaryDirectory() as d:
        witness(Path(d))
    sys.exit(0)


with tempfile.TemporaryDirectory() as d:
    root = Path(d)
    snapshot("backup-tcp", TRANSPORT, root/"blank", error="no valid commit page")
    deadlines = {}
    rejections = 0
    with serve(n, "--initialize", "--group-sets", "8",
               "--work-budgets", "--async-checkpoint", "--defer-mirrors",
               *(["--skip-empty"] if fast else [])) as (p, client):
        start = time.monotonic_ns()
        for version in range(1, 7):
            for i in range(0, len(keys), 32):
                # This burst can temporarily fill the source bank while
                # copying. Retry only an explicit capacity refusal, never a
                # timeout or a lost response. Every SET here is idempotent.
                waiting = keys[i:i+32]
                deadline = time.monotonic() + 8
                while waiting:
                    with client.pipeline(transaction=False) as pipe:
                        for k in waiting:
                            pipe.set(k, value(k, version))
                        results = pipe.execute(raise_on_error=False)
                    assert len(results) == len(waiting)
                    for r in results:
                        assert r is True or (isinstance(r, redis.ResponseError) and
                                             str(r).endswith("storage capacity reached")), str(r)
                    waiting = [k for k, r in zip(waiting, results) if r is not True]
                    if waiting:
                        rejections += len(waiting)
                        assert time.monotonic() < deadline, "cleaner failed to free space"
                        time.sleep(.025)
        elapsed = time.monotonic_ns() - start
        for group in groups:
            assert client.delete(group[0]) == 1
            assert client.pexpire(group[1], 300000)
            deadlines[group[1]] = int(1000*time.time()) + client.pttl(group[1])
        stats_before_kill = client.info()
        switches = stats_before_kill["checkpoints"]
        assert switches >= n, switches
        p.kill()
        assert p.wait(12) == -signal.SIGKILL

    before = stats()
    snapshot("backup-tcp", TRANSPORT, root/"wrong", 2 if n == 1 else 1, "NVMe slice mismatch")
    snapshot("backup-tcp", TRANSPORT, root/"small", limit=1, error="capacity")
    saved = root/"image"
    snapshot("backup-tcp", TRANSPORT, saved)
    snapshot("backup-tcp", TRANSPORT, saved, error="exists")
    snapshot("backup-tcp", TRANSPORT, root/"repeat")
    record = (saved/"data/manifest.json").read_bytes()
    assert record == (root/"repeat/data/manifest.json").read_bytes()
    entries = json.loads(record)["files"]
    assert all(r["bytes"] == 64*1024*1024//n for r in entries)
    after = stats()
    assert after[0] > before[0] and after[1:] == before[1:], (before, after)

    with serve(n) as (_, client):
        verify(client)
    snapshot("restore", saved, root/"restored")
    prefix = root/"restored/data/db"
    cmd = ["./towerd", "--file", prefix, "--pages", str(entries[0]["bytes"]//4096),
           "--keys", str(capacity), "--shards", str(n), "--reactor"]
    with process(cmd, env=env) as server:
        wait_port("127.0.0.1", 6380, 10, server)
        with redis.Redis(host="127.0.0.1", port=6380, password=env["TOWER_PASSWORD"],
                         socket_timeout=12) as client:
            verify(client)
            assert client.set(keys[0], b"new")
            assert client.get(keys[0]) == b"new"
    with (saved / f"data/db.{n}.0").open("r+b") as f:
        f.seek(-1, 2)
        f.write(b"!")
    snapshot("restore", saved, root/"damage", error="manifest mismatch")
    print(f"SPDK export verified owners={n} keys=512 switches={switches} "
          f"read_bytes={after[0]-before[0]} source_writes=0 source_unmaps=0 retries={rejections}", flush=True)
    if mode:
        fields = ("checkpoint_bank_pages", "checkpoint_min_free_pages", "checkpoint_skipped_slots",
                  "checkpoint_shadow_pages", "checkpoint_published_pages", "checkpoint_aborts",
                  "checkpoint_mirrored_records", "checkpoint_deferred_records", "pages_written",
                  "checkpoint_read_peak", "skip_empty", "checkpoints")
        sample = {k: stats_before_kill[k] for k in fields}
        assert bool(sample["skip_empty"]) == (sample["checkpoint_skipped_slots"] > 0) == fast
        assert sample["checkpoint_read_peak"] <= 4 and not sample["checkpoint_aborts"]
        sample.update(case=mode, retries=rejections, set_ns=elapsed, checked=512)
        print("BURST", json.dumps(sample), flush=True)
