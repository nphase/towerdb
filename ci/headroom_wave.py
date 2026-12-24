# SPDX-License-Identifier: BUSL-1.1
"""Replay one changing population against two fixed thresholds and an adaptive one."""
import json
import os
from pathlib import Path
import random
import tempfile
import time
import uuid

from durable_report import check
from resume_capacity import kill, serve, target

ORDER = "FHTTHF"
PHASES = (180, 276, 240, 276, 180)
SIZES = (3584, 5632, 8192)
FIELDS = ("keys", "checkpoint_active_pages", "ring_gap_pages", "ring_wraps",
          "checkpoint_retired_pages", "ring_relocated_pages", "ring_async_commits",
          "commit_generations", "checkpoints", "pages_written", "checkpoint_min_free_pages",
          "storage_refusals", "key_limit_refusals", "reclaim_headroom", "ring_start_pct")
KEYS = [i.to_bytes(8, "little")*32 for i in range(max(PHASES))]


def quiet(client, previous=None):
    stop = time.monotonic()+30
    last = None
    while time.monotonic() < stop:
        info = client.info()
        row = {k: info[k] for k in FIELDS}
        if info["reclaim_headroom"]:
            row.update({k: info[k] for k in ("ring_indexed_pages", "ring_trigger_pages")})
        if row == last and (previous is None or row["checkpoints"] > previous):
            return row
        last = row
        time.sleep(.1)
    raise RuntimeError("no stable sample")


def exercise(client, expected, phase, rng):
    n = PHASES[phase]
    requests = []
    # Remove the tail before resizing existing records. Each phase
    # rewrites every remaining record and then shuffles six more passes.
    for turn in range(7):
        ids = list(range(n))
        rng.shuffle(ids)
        if not turn:
            ids = list(range(n, len(expected))) + ids
        for i in ids:
            width = 0 if n == 180 else 2 if n == 276 else i % 3
            payload = (bytes([phase, turn])+i.to_bytes(2, "little"))*(SIZES[width]//4)
            requests.append((i, payload if i < n else None))
    check(len(requests) % 3 == 0, "partial mix")
    written = deletes = 0
    with client.pipeline(transaction=False) as pipe:
        for start in range(0, len(requests), 3):
            replies = []
            for slot, (i, value) in enumerate(requests[start:start+3]):
                if value is None:
                    pipe.delete(KEYS[i])
                    del expected[i]
                    deletes += 1
                    replies.append(1)
                else:
                    pipe.set(KEYS[i], value)
                    expected[i] = value
                    written += len(value)
                    replies.append(True)
                for j in range(5 if slot == 2 else 6):
                    k = i if j == 0 else rng.randrange(n)
                    pipe.get(KEYS[k])
                    replies.append(expected.get(k))
            check(pipe.execute() == replies, "write refusal or GET mismatch")
    return dict(mutations=len(requests), deletes=deletes, payload=written, gets=len(requests)//3*17)


def run(root, mode):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 1024*4096)
    extra = ["--reclaim-headroom"] if mode == "H" else ["--ring-start-pct", "85" if mode == "F" else "90"]
    expected, stages = {}, []
    rng = random.Random(4242)
    with target(root, images, "hot") as counters:
        with serve(1, "--ring", "--nvme-stats", "--async-reclaim", "--coalesce-reclaim",
                   "--work-budgets", "--async-probes", "--coalesce-reclaim-reads", "--dense-index",
                   "--initialize", *extra, limit=len(KEYS)) as (proc, client):
            initial = quiet(client)
            before = counters()["bytes_written"]
            for phase, n in enumerate(PHASES):
                summary = exercise(client, expected, phase, rng)
                row = quiet(client)
                check(row["keys"] == len(expected) == n and not row["storage_refusals"], "population")
                stages.append(dict(**summary, sample=row))
            check(client.execute_command("TOWER.CHECKPOINT") == b"QUEUED", "checkpoint")
            final = quiet(client, row["checkpoints"])
            kill(proc)
        after = counters()["bytes_written"]
    with target(root, images, "cold"):
        with serve(1, "--ring", "--reclaim-headroom", "--ring-start-pct", "95",
                   limit=len(KEYS), seastar=True) as (proc, client):
            cold = client.info()
            check(cold["keys"] == len(expected) and cold["ring_indexed_pages"] == len(expected),
                  "wrong recovered population")
            for i, key in enumerate(KEYS):
                check(client.get(key) == expected.get(i), "wrong recovered state")
            kill(proc)
    return dict(mode=mode, initial=initial, stages=stages, final=final, before=before,
                after=after, checked=len(KEYS), recovered=cold["keys"])


if __name__ == "__main__":
    for mode in ORDER:
        with tempfile.TemporaryDirectory() as directory:
            print(json.dumps(run(Path(directory), mode), sort_keys=True), flush=True)
