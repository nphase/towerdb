# SPDX-License-Identifier: BUSL-1.1
"""Read INFO across real concurrent group publications and forced cleanup."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import uuid

from durable_report import check
from network import encode, reply
from reactor_group import shard
from resume_capacity import four_controllers, kill, serve, target
from spdk_group import connect

COUNT = 1024


def trial(root, fua):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 512*4096)
    opts = dict(nvme_set=four_controllers(root), limit=64)
    flags = ["--test-descriptor-fua"] if fua else []
    ids = [str(i).encode() for i in range(500)]
    keys = [[k for k in ids if shard(k, 4) == i][:16] for i in range(4)]

    def data(owner, i):
        return bytes([owner])+i.to_bytes(4, "little")+bytes(8187)

    def update(owner):
        with closing(connect()) as peer:
            for start in range(0, COUNT, 8):
                peer.socket.sendall(b"".join(encode("SET", keys[owner][i%16], data(owner, i))
                                             for i in range(start, start+8)))
                for _ in range(8):
                    check(reply(peer.stream) == b"+OK", "SET error")

    with target(root, images, "init"):
        with serve(4, "--ring", "--initialize", **opts) as (proc, admin):
            kill(proc)
    with target(root, images, "mixed", pollers=1, flush=("aio", None, None)):
        with serve(4, "--ring", "--nvme-stats", "--async-reclaim", "--coalesce-reclaim",
                   "--work-budgets", "--group-sets", "8", *flags, **opts) as (proc, client):
            samples = changes = mismatches = largest = 0
            previous = 0
            with ThreadPoolExecutor(4) as pool:
                work = [pool.submit(update, i) for i in range(4)]
                while not all(f.done() for f in work):
                    info = client.info()
                    total = info["pages_written"]
                    gap = sum(info[f"reactor_{i}_pages_written"] for i in range(4))-total
                    largest = max(largest, abs(gap))
                    mismatches += bool(gap)
                    samples += 1
                    changes += total > previous
                    previous = total
                for future in work:
                    future.result()
            state = client.info()
            check(samples > 20 and changes > 10 and state["checkpoints"] and
                  state["storage_refusals"] == 0, "not enough concurrent writes")
            kill(proc)
    with target(root, images, "reopen"):
        with serve(4, "--ring", **opts) as (proc, admin):
            check(admin.dbsize() == 64, "key count after reopen")
            for owner, group in enumerate(keys):
                for i, key in enumerate(group):
                    check(admin.get(key) == data(owner, COUNT-16+i), "stale value")
            kill(proc)
    return dict(binary=hashlib.sha256(Path("towerd").read_bytes()).hexdigest(), fua=fua,
                sets=4*COUNT, checked=64, samples=samples, changes=changes, mismatches=mismatches,
                largest=largest, cleanings=state["checkpoints"])


if __name__ == "__main__":
    bad = 0
    with Path(sys.argv[1]).open("x") as out:
        for mode in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                result = trial(Path(tmp), mode)
                print(json.dumps(result, sort_keys=True), file=out, flush=True)
                bad += result["mismatches"]
    check(not bad, f"inconsistent page totals in {bad} samples")
