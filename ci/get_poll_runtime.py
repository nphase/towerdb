# SPDX-License-Identifier: BUSL-1.1
"""Check pipelined visibility and cross-runtime restarts with the optional GET poll."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
import uuid

from compact_collision import OPTIONS
from durable_report import check
from get_poll_report import COUNTERS, verify_runtime
from get_poll_trial import FLAG
from join_burst import COUNT, ROUNDS, WORKERS, key, value
from resume_capacity import kill, serve, target


def worker(client, lane):
    # Disjoint writers. A group of three SETs has seventeen GETs.
    ids = range(lane, COUNT, WORKERS)
    with client.pipeline(transaction=False) as p:
        for version in range(1, ROUNDS+1):
            expected = []
            for j,i in enumerate(ids):
                payload = value(i,version)
                p.set(key(i),payload)
                expected.append(True)
                for _ in range(5 + (j%3 != 2)):
                    p.get(key(i))
                    expected.append(payload)
            check(p.execute() == expected, "wrong value behind a pipelined SET")


def run(root, seastar, enabled):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 512*4096)
    with target(root, images, "live"):
        with serve(1, *OPTIONS, "--initialize", "--dense-index", "--pace-groups",
                   "--scale-reclaim", "--resume-gets", "maintenance", "--coalesce-reclaim-reads",
                   "--reuse-reclaim-reads", *([FLAG] if enabled else []),
                   limit=COUNT, seastar=seastar) as (proc, client):
            for first in range(0, COUNT, 6):
                check(client.msetnx({key(i): value(i, 0) for i in range(first, first+6)}), "load")
            check(not client.info()["async_gets"], "unexpected preload reads")
            with ThreadPoolExecutor(max_workers=WORKERS) as pool:
                list(pool.map(lambda i: worker(client, i), range(WORKERS)))
            after = client.info()
            check(after["keys"] == COUNT and after["poll_gets_before_service"] == enabled, "mode")
            kill(proc)
    with target(root, images, "cold"):
        with serve(1, "--ring", "--ring-start-pct", "95", limit=COUNT,
                   seastar=not seastar) as (proc, client):
            check(client.dbsize() == COUNT and not client.info()["poll_gets_before_service"], "restart")
            for i in range(COUNT):
                check(client.get(key(i)) == value(i, ROUNDS) and client.pttl(key(i)) == -1, "cold value")
            kill(proc)
    return dict(seastar=seastar, reopened_seastar=not seastar, checked=COUNT,
                sets=COUNT*ROUNDS, gets=COUNT*ROUNDS*17//3, wraps=after["ring_wraps"],
                cleanups=after["ring_async_commits"], refused=after["storage_refusals"],
                **{k:after[k] for k in ("poll_gets_before_service","read_depth","async_gets",*COUNTERS)
                   if k in after})


if __name__ == "__main__":
    rows = []
    for seastar in (False, True):
        for enabled in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                rows.append(run(Path(tmp), seastar, enabled))
                print(json.dumps(rows[-1], sort_keys=True), flush=True)
    verify_runtime(rows)
