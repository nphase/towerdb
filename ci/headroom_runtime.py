# SPDX-License-Identifier: BUSL-1.1
"""Cross the computed threshold exactly, churn, then inspect with the other SPDK runtime."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
import time
import uuid

from join_burst import COUNT, ROUNDS, WORKERS, key, value, worker
from compact_collision import OPTIONS
from durable_report import check
from resume_capacity import kill, serve, target


def run(root, seastar, dense):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 512*4096)
    index = "--dense-index" if dense else "--compact-index"
    with target(root, images, "hot"):
        with serve(1, *OPTIONS, "--initialize", index, "--reclaim-headroom",
                   "--pace-groups", "--scale-reclaim", "--resume-gets", "maintenance",
                   "--coalesce-reclaim-reads", "--reuse-reclaim-reads",
                   limit=COUNT+20, seastar=seastar) as (proc, client):
            for first in range(0, COUNT, 6):
                check(client.msetnx({key(i): value(i, 0) for i in range(first, first+6)}), "initial load")
            before = client.info()
            check(before["reclaim_headroom"] == 1 and before["ring_indexed_pages"] == COUNT*3
                  and before["ring_trigger_pages"] == 432 and not before["checkpoints"], "wrong live floor")
            for i in range(23):
                check(client.set(key(i), value(i, 99)), "warm overwrite")
            below = client.info()
            check(below["checkpoint_active_pages"] == 429 and not below["checkpoints"],
                  "cleaner ran before adaptive threshold")
            check(client.set(key(23), value(23, 99)), "crossing overwrite")
            until = time.monotonic()+10
            while not client.info()["checkpoints"]:
                check(time.monotonic() < until, "cleaner did not start")
                time.sleep(.001)
            for i in range(COUNT):
                check(client.get(key(i)) == value(i, 99 if i < 24 else 0), "wrong crossing value")
            # Hold the namespace size fixed. Shrink below the lower
            # clamp, grow through the upper clamp, then return to 120.
            for i in range(40):
                check(client.delete(key(i)) == 1, "delete")
            small = client.info()
            check(small["ring_indexed_pages"] == 240 and small["ring_trigger_pages"] == 379,
                  "trigger did not decrease after deletion")
            for i in [*range(40), *range(COUNT, COUNT+20)]:
                check(client.set(key(i), value(i, 77)), "regrowth")
            large = client.info()
            check(large["ring_indexed_pages"] == 420 and large["ring_trigger_pages"] == 455,
                  "trigger did not respect the upper limit")
            for i in range(COUNT, COUNT+20):
                check(client.get(key(i)) == value(i, 77) and client.delete(key(i)) == 1, "extension")
            with ThreadPoolExecutor(max_workers=WORKERS) as pool:
                list(pool.map(lambda lane: worker(client, lane), range(WORKERS)))
            after = client.info()
            check(after["ring_indexed_pages"] == COUNT*3 and after["ring_trigger_pages"] == 432 and
                  not after["storage_refusals"] and after["ring_wraps"] >= 2, "missing sustained work")
            kill(proc)

    with target(root, images, "cold"):
        with serve(1, "--ring", "--reclaim-headroom", "--ring-start-pct", "95", limit=COUNT,
                   seastar=not seastar) as (proc, client):
            cold = client.info()
            check(cold["keys"] == COUNT and cold["ring_indexed_pages"] == 360 and
                  cold["ring_trigger_pages"] == 480 and not cold["checkpoints"], "cold headroom mismatch")
            for i in range(COUNT):
                check(client.get(key(i)) == value(i, ROUNDS) and client.pttl(key(i)) == -1, "wrong cold state")
            kill(proc)
    return dict(seastar=seastar, dense=dense, checked=COUNT, overwrites=COUNT*ROUNDS+24,
                deletes=60, inserts=60, low=small["ring_trigger_pages"], high=large["ring_trigger_pages"],
                below=below["checkpoint_active_pages"], threshold=before["ring_trigger_pages"],
                cold_threshold=cold["ring_trigger_pages"], pages=cold["ring_indexed_pages"],
                cleanups=after["ring_async_commits"], wraps=after["ring_wraps"])


if __name__ == "__main__":
    for seastar in (False, True):
        for dense in (False, True):
            with tempfile.TemporaryDirectory() as root:
                print(json.dumps(run(Path(root), seastar, dense), sort_keys=True), flush=True)
