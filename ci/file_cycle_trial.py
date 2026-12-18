# SPDX-License-Identifier: BUSL-1.1
"""One scheduled 85/15 run on fresh file-backed SPDK targets with an authenticated client."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from resume_capacity import HOST, certificates, env, four_controllers, kill, serve, target
from allocator_trial import OPTIONS
from cycle_ledger import expires, key, layout, replay, value
from durable_report import check
from file_cycle_report import initial, validate
from fill_report import read

CONFIG = ("shards", "ring", "cache_mib", "keys", "checkpoints", "native_mtls", "nvme_shard_pages",
          "nvme_set_members", "rejected_commands", "storage_refusals", "pages_written", "pages_read",
          "commit_generations", "read_depth", "async_writes", "async_probes", "async_reclaim",
          "coalesce_reclaim", "group_sets", "pace_groups", "work_budgets", "async_expiry",
          "ring_start_pct", "scale_reclaim", "pack_reclaim")
PER_OWNER = ("cpu", "keys", "async_commits", "joined_sets", "storage_refusals",
             "key_limit_refusals", "ring_async_commits", "ring_async_extents",
             "ring_limit_hits", "expiry_reads", "expiry_commits", "ring_packed_pages_saved")


def snapshot(client):
    info = client.info()
    check(info["durability"] == "durable", "expected durable server")
    config = {k: info[k] for k in CONFIG}
    if "reclaim_pause_us" in info:
        config["reclaim_pause_us"] = info["reclaim_pause_us"]
    return dict(config, owners=[{k: info[f"reactor_{i}_{k}"] for k in PER_OWNER} for i in range(4)])


def issue(path, root, client, count, seconds, rate, *, command=None):
    cmd = command or [
        "taskset", "-c", "10,11", "./latency", "--churn-ms", "100", "--preload-msetnx", "4",
        "--windows-stream", "--poll-workers", "2", "--tls", HOST, root/"server-ca.crt",
        root/"client.crt", root/"client.key", "6502", "20", str(rate), str(seconds), str(count)]
    start = time.monotonic_ns()
    name = path / "client"
    with name.open("x") as log, subprocess.Popen(cmd, stdout=log, env=env) as driver:
        try:
            # Read the flushed preload report while the client is setting up
            # its timed connections. Check the exact publication boundary later.
            with name.open() as stream:
                for prefix in ("keys=", "PRELOAD "):
                    line = ""
                    while not line.endswith("\n"):
                        line += stream.readline()
                        if not line.endswith("\n"):
                            check(driver.poll() is None and time.monotonic_ns()-start < 2400*10**9,
                                  "client stopped during preload")
                            time.sleep(.01)
                    check(line.startswith(prefix), "unexpected preload header")
            before = snapshot(client)
            print("preloaded", before["keys"], before["pages_written"], flush=True)
            status = driver.wait(seconds + 600)
            check(status in (0, 3), "load generator failure")
        finally:
            if driver.poll() is None:
                kill(driver)
    return dict(case=path.name, status=status, before=before, end=snapshot(client),
                elapsed_ns=time.monotonic_ns()-start)


def recover(path, root, images, opts, result):
    count = result["before"]["keys"]
    (path/"result").write_text(json.dumps(result))
    row = read(path)
    events, versions, digest = replay(row)
    check(row.pop("VERSIONS") == {f"k{i}": v for i, v in enumerate(versions)}, "client ledger")
    print("reopening", row["GET"]["p99_ns"], row["CAPACITY"], flush=True)
    # Let even the last expiring mutation pass its deadline before verification.
    time.sleep(.12)
    with target(root, images, 1) as media:
        start = time.monotonic_ns()
        with serve(4, "--ring", "--ring-start-pct", "95", **opts) as (proc, client):
            row["open_ns"] = time.monotonic_ns() - start
            row["reopened"] = client.info()["commit_generations"]
            row["checked"] = []
            for owner in range(4):
                ids = [i for i, slot in enumerate(layout(count)) if slot == owner]
                for pos in range(0, len(ids), 32):
                    batch = ids[pos:pos+32]
                    got = client.mget([key(i) for i in batch])
                    expected = [None if expires(versions[i]) else value(i, versions[i]) for i in batch]
                    check(got == expected, f"recovery mismatch owner {owner}, offset {pos}")
                row["checked"].append(len(ids))
            kill(proc)
        row["verify_writes"] = media()["bytes_written"]
    row.update(digest=digest, model=events)
    return row


def run(path, root, large, legacy_info):
    count, pages, seconds = (1000000, 580000, 60) if large else (16000, 9600, 8)
    sizes = initial(count)
    check(max(o["pages"] for o in sizes) < (pages-7)*3//4, "preload reaches cleaning trigger")
    images = {root / f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, pages * 4096)
    certificates(root)
    opts = dict(startup=300, limit=count//4 + count//40, nvme_set=four_controllers(root), mtls=(HOST, root))
    flags = list(OPTIONS)
    flags[flags.index("--ring-start-pct")+1] = "75"
    flags += ["--scale-reclaim", "--pack-reclaim"]
    print("starting", count, sizes, flush=True)
    with target(root, images, 0) as media:
        with serve(4, "--initialize", *flags, **opts) as (proc, client):
            result = issue(path, root, client, count, seconds, 3000)
            kill(proc)
        result["written"] = media()["bytes_written"]
    row = recover(path, root, images, opts, result)
    row.update(initial=sizes, coherent_info=not legacy_info,
               info_sampler="prior" if legacy_info else "reader")
    validate(row)
    (path/"verified.json").write_text(json.dumps(row, separators=(",", ":")) + "\n")
    print("verified", row["checked"], flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--million", action="store_true")
    cli.add_argument("--legacy-info", action="store_true",
                     help="allow separate owner and total snapshots on builds through b5f74b5")
    args = cli.parse_args()
    check(args.output.name.startswith("cycle-"), "use a new cycle- directory")
    args.output.mkdir()
    os.sched_setaffinity(0, {9})
    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        run(args.output, Path(tmp), args.million, args.legacy_info)
