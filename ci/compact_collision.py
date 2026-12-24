# SPDX-License-Identifier: BUSL-1.1
"""Force four short-tag aliases across slot zero on native and Seastar SPDK servers."""
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import uuid

from durable_report import check
from reactor_group import key_hash
from resume_capacity import kill, serve, target

KEYS = [bytes(248)+i.to_bytes(8, "little") for i in (98378, 183250, 216948, 248846)]
OPTIONS = ["--ring", "--nvme-stats", "--cache-mib", "0", "--work-budgets", "--async-probes",
           "--async-reclaim", "--coalesce-reclaim", "--pack-reclaim", "--expiry-budget", "8",
           "--async-expiry", "--coalesce-mset", "--group-sets", "8"]


def trial(root, seastar, compact, *, dense=False, word=False):
    check(not (dense and word), "conflicting layouts")
    flag = "--word-index" if word else "--dense-index" if dense else "--compact-index"
    limit = 35 if word else 34 if dense else 32
    info_key = "word_index" if word else "dense_index" if dense else "compact_index"
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 512 * 4096)
    initial = [bytes([i+1])*8192 for i in range(3)]
    a, b, c, d = KEYS
    hashes = [key_hash(k) for k in KEYS]
    check(len({h >> 32 for h in hashes}) == 4 and
          all(h % 40 == 39 and ((h >> 32) ^ (h >> 56)) & 65535 == 2245 for h in hashes), "collision keys")
    with target(root, images, "live"):
        extra = [flag] if compact else []
        with serve(1, *OPTIONS, "--initialize", *extra, seastar=seastar,
                   limit=limit if compact else 32) as (proc, client):
            check(client.info().get(info_key, 0) == int(compact), "warm index")
            check(client.msetnx(dict(zip(KEYS, initial))), "conditional batch")
            check(not client.msetnx({d: b"partial", c: b"oops"}), "alias conflict")
            reads = []
            for key, value in zip(KEYS, initial+[None]):
                start = client.info()["nvme_read_commands"]
                check(client.get(key) == value, "candidate mismatch")
                reads.append(client.info()["nvme_read_commands"]-start)
            check(reads == ([1, 2, 3, 3] if compact else [1, 1, 1, 0]), f"wrong candidate reads {reads}")
            check(client.set(b, b"short", px=20), "expiry update")
            end = time.monotonic()+5
            while client.dbsize() != 2 and time.monotonic() < end:
                time.sleep(.01)
            check(client.dbsize() == 2 and client.pttl(b) == -2 and client.get(c) == initial[2], "expiry chain")
            check(client.msetnx({d: initial[1], b: initial[2]}), "reuse deleted slot")
            for i in range(400):
                value = i.to_bytes(4, "little") * 2048
                check(client.set(c, value), "overwrite")
                if i % 31 == 0:
                    check(client.get(c) == value and client.get(d) == initial[1], "stale alias")
            check(client.delete(a) == 1 and client.get(a) is None, "erase head")
            info = client.info()
            check(info["ring_wraps"] >= 2 and info["ring_async_commits"] and
                  info["reactor_expiry_commits"] and not info["storage_refusals"], "insufficient churn")
            kill(proc)
    with target(root, images, "reopen"):
        extra = [] if compact else [flag]
        with serve(1, "--ring", *extra, seastar=not seastar,
                   limit=limit if not compact else 32) as (proc, client):
            check(client.info().get(info_key, 0) == int(not compact) and client.dbsize() == 3, "cold index")
            for key, expected in zip(KEYS, [None, initial[2], value, initial[1]]):
                check(client.get(key) == expected and client.pttl(key) == (-2 if expected is None else -1),
                      "cold value or TTL")
            kill(proc)
    return dict(seastar=seastar, compact=compact, reads=reads, overwrites=400, checked=4,
                wraps=info["ring_wraps"], expiries=info["reactor_expiry_commits"],
                cleanings=info["ring_async_commits"], relocated=info["ring_relocated_pages"])


if __name__ == "__main__":
    with Path(sys.argv[1]).open("x") as out:
        for runtime in (False, True):
            for compact in (False, True):
                with tempfile.TemporaryDirectory() as tmp:
                    row = trial(Path(tmp), runtime, compact)
                print(json.dumps(row, sort_keys=True), file=out, flush=True)
