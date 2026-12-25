# SPDX-License-Identifier: BUSL-1.1
"""Cold-reader and cached-key publication checks on both SPDK runtimes."""
from concurrent.futures import ThreadPoolExecutor
import argparse
import json
import os
from pathlib import Path
import tempfile
import uuid

from compact_collision import OPTIONS
from durable_report import check
from replay_trial import digest
from resume_capacity import kill, serve, target

COUNT = 120
ROUNDS = 10
WORKERS = 8


def key(i):
    return i.to_bytes(8, "little") * 32


def value(i, version):
    return bytes([i, version]) * 4096


def mixed_value(i, version):
    # Start with the original full-size population. Rotate widths so
    # every writer overwrites both long and short records.
    slot = (i // WORKERS + version) % 4
    size = 8192 if not version or not slot else 512 if slot == 1 else 128
    return value(i, version)[:size]


def worker(client, lane, payload_for=value):
    # Each key has exactly one writer. A GET right behind its SET on
    # the same socket must see that version, even during relocation.
    ids = range(lane, COUNT, WORKERS)
    with client.pipeline(transaction=False) as p:
        for version in range(1, ROUNDS+1):
            expected = []
            for i in ids:
                payload = payload_for(i, version)
                p.set(key(i), payload)
                p.get(key(i))
                expected.extend((True, payload))
            check(p.execute() == expected, "incorrect pipelined value")


def run(root, seastar, cached, *, pack=False):
    payload_for = mixed_value if pack else value
    option = "--pack-reclaim-set" if pack else "--join-reclaim-set"
    # Overwriting every record in the same order can retire a whole
    # prefix without copying anything. Interleave 24 untouched records
    # with the 120 mutable ones, maintaining similar initial occupancy.
    pages = 608 if pack else 512
    population = COUNT + COUNT//5 if pack else COUNT
    ids = list(range(COUNT))
    if pack:
        ids = [i for j in range(COUNT//5) for i in (*range(5*j,5*j+5), COUNT+j)]
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, pages*4096)
    extra = ["--overwrite-cache-mib", "1"] if cached else []
    with target(root, images, "live"):
        with serve(1, *OPTIONS, "--initialize", "--dense-index", option,
                   "--pace-groups", "--scale-reclaim", "--resume-gets", "maintenance",
                   "--coalesce-reclaim-reads", "--reuse-reclaim-reads", *extra,
                   limit=population, seastar=seastar) as (proc, client):
            for first in range(0, population, 6):
                check(client.msetnx({key(i): value(i, 0) for i in ids[first:first+6]}), "load")
            before = client.info()
            check(before["join_reclaim_set"] == 1 and not before["checkpoints"]
                  and before.get("pack_reclaim_set", 0) == pack, "initial state")
            with ThreadPoolExecutor(max_workers=WORKERS) as pool:
                list(pool.map(lambda i: worker(client, i, payload_for), range(WORKERS)))
            after = client.info()
            check(after["keys"] == population and not after["storage_refusals"] and
                  after["reclaim_sets"] and after["ring_wraps"] >= 2, "no shared publication or wrap")
            kill(proc)

    if pack:
        check(0 < after["ring_packed_sets"] <= after["reclaim_sets"], "no packed cleanup SET")
        original = [digest(path) for path in images]
    with target(root, images, "cold") as counters:
        with serve(1, "--ring", "--ring-start-pct", "95", limit=population,
                   seastar=not seastar) as (proc, client):
            check(client.dbsize() == population, "wrong cold population")
            for i in range(population):
                expected = payload_for(i, ROUNDS if i<COUNT else 0)
                check(client.get(key(i)) == expected and client.pttl(key(i)) == -1, "cold value")
            kill(proc)
        if pack:
            writes = sum(counters()["bytes_written"])
    extra_stats = {}
    if pack:
        check(not writes and original == [digest(path) for path in images], "cold image changed")
        extra_stats = dict(packed=after["ring_packed_sets"], cold_writes=writes, images=original,
                           binaries={name:digest(Path(name)) for name in ("towerd", "towerd_seastar")})
    return dict(seastar=seastar, cached=cached, checked=population, sets=COUNT*ROUNDS, **extra_stats,
                groups=after["async_commits"]-before["async_commits"], followers=after["joined_sets"],
                shared=after["reclaim_sets"], probes=after["reclaim_set_probes"],
                cleanups=after["ring_async_commits"], wraps=after["ring_wraps"])


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--shared", action="store_true", help="mix widths and pack joined SETs")
    args = cli.parse_args()
    for seastar in (False, True):
        for cached in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                print(json.dumps(run(Path(tmp), seastar, cached, pack=args.shared), sort_keys=True), flush=True)
