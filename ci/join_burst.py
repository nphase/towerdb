# SPDX-License-Identifier: BUSL-1.1
"""Cold-reader and cached-key publication checks on both SPDK runtimes."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
import uuid

from compact_collision import OPTIONS
from durable_report import check
from resume_capacity import kill, serve, target

COUNT = 120
ROUNDS = 10
WORKERS = 8


def key(i):
    return i.to_bytes(8, "little") * 32


def value(i, version):
    return bytes([i, version]) * 4096


def worker(client, lane):
    # Each key has exactly one writer. A GET right behind its SET on
    # the same socket must see that version, even during relocation.
    ids = range(lane, COUNT, WORKERS)
    with client.pipeline(transaction=False) as p:
        for version in range(1, ROUNDS+1):
            expected = []
            for i in ids:
                payload = value(i, version)
                p.set(key(i), payload)
                p.get(key(i))
                expected.extend((True, payload))
            check(p.execute() == expected, "incorrect pipelined value")


def run(root, seastar, cached):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 512*4096)
    extra = ["--overwrite-cache-mib", "1"] if cached else []
    with target(root, images, "live"):
        with serve(1, *OPTIONS, "--initialize", "--dense-index", "--join-reclaim-set",
                   "--pace-groups", "--scale-reclaim", "--resume-gets", "maintenance",
                   "--coalesce-reclaim-reads", "--reuse-reclaim-reads", *extra,
                   limit=COUNT, seastar=seastar) as (proc, client):
            for first in range(0, COUNT, 6):
                check(client.msetnx({key(i): value(i, 0) for i in range(first, first+6)}), "load")
            before = client.info()
            check(before["join_reclaim_set"] == 1 and not before["checkpoints"], "initial state")
            with ThreadPoolExecutor(max_workers=WORKERS) as pool:
                list(pool.map(lambda i: worker(client, i), range(WORKERS)))
            after = client.info()
            check(after["keys"] == COUNT and not after["storage_refusals"] and
                  after["reclaim_sets"] and after["ring_wraps"] >= 2, "no shared publication or wrap")
            kill(proc)

    with target(root, images, "cold"):
        with serve(1, "--ring", "--ring-start-pct", "95", limit=COUNT,
                   seastar=not seastar) as (proc, client):
            check(client.dbsize() == COUNT, "wrong cold population")
            for i in range(COUNT):
                check(client.get(key(i)) == value(i, ROUNDS) and client.pttl(key(i)) == -1, "cold value")
            kill(proc)
    return dict(seastar=seastar, cached=cached, checked=COUNT, sets=COUNT*ROUNDS,
                groups=after["async_commits"]-before["async_commits"], followers=after["joined_sets"],
                shared=after["reclaim_sets"], probes=after["reclaim_set_probes"],
                cleanups=after["ring_async_commits"], wraps=after["ring_wraps"])


if __name__ == "__main__":
    for seastar in (False, True):
        for cached in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                print(json.dumps(run(Path(tmp), seastar, cached), sort_keys=True), flush=True)
