# SPDX-License-Identifier: BUSL-1.1
"""Check both ends of the routed ID space on a fresh 512 MiB RAM namespace."""
import json
from pathlib import Path
import signal
import subprocess
import sys
import time

import redis
from route_capacity import LIMIT, parse, plan
from route_trial import serve, shard
from durable_report import check

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from live_capacity import load_range, verify_range

OWNERS = 4
PAGES = 32768
KEYS = 8190


def boundary(high):
    # Find the longest prefix or suffix before a single owner runs out of
    # index slots. Check the independent hash with the production scanner.
    counts = [0] * OWNERS
    for n in range(OWNERS * KEYS + 1):
        i = LIMIT - 1 - n if high else n
        owner = shard(i.to_bytes(8, "little"), OWNERS)
        if counts[owner] == KEYS:
            first = LIMIT - n if high else 0
            raw = subprocess.check_output(["./route_counts", str(first), str(n), "4"])
            row = parse(raw)
            layout = plan(row["bins"], OWNERS)
            check(layout["counts"] == counts and layout["pages"] == PAGES, "routing mismatch")
            return first, n, counts, i, owner
        counts[owner] += 1
    raise AssertionError("no boundary")


def snapshot(client, counts, failures):
    info = client.info()
    totals = [info[f"reactor_{i}_keys"] for i in range(OWNERS)]
    check(info["keys"] == sum(counts) and totals == counts and info["ring"] == 1 and
          info["ring_start_pct"] == 75 and info["nvme_shard_pages"] == PAGES and
          info["nvme_namespace_pages"] == OWNERS * PAGES and info["checkpoints"] == 0 and
          info["storage_refusals"] == info["key_limit_refusals"] == failures, "server totals")
    return dict(keys=totals, refusals=failures, pages_written=info["pages_written"],
                checkpoints=info["checkpoints"], generations=info["commit_generations"])


def run(folder):
    first, count, counts, extra, owner = boundary(folder.name.endswith("-high"))
    witness = folder / "witness"
    key = extra.to_bytes(8, "little")
    print("loading", first, count, counts, flush=True)
    with serve(OWNERS, "--initialize", "--ring", limit=KEYS) as (server, client):
        load = load_range(client, witness, first, count, OWNERS)
        snapshot(client, counts, 0)
        try:
            client.set(key, bytes(8192), nx=True)
        except redis.ResponseError as exc:
            check("capacity" in str(exc), "unexpected refusal")
        else:
            raise ValueError("admitted excess key")
        before = snapshot(client, counts, 1)
        server.kill()
        check(server.wait(12) == -signal.SIGKILL, "expected process loss")
    begin = time.monotonic_ns()
    with serve(OWNERS, "--ring", limit=KEYS, startup=60) as (_, client):
        reopen = time.monotonic_ns() - begin
        verify = verify_range(client, witness, OWNERS)
        check(client.get(key) is None, "refused key survived")
        after = snapshot(client, counts, 0)
    check(before["generations"] == after["generations"], "generation changed")
    result = dict(load=load, verify=verify, refused_id=extra, full_owner=owner, before=before,
                  after=after, reopen_ns=reopen, pages_per_owner=PAGES, keys_per_owner=KEYS)
    print(json.dumps(result), flush=True)
    (folder / "result").write_text(json.dumps(result) + "\n")


if __name__ == "__main__":
    run(Path(sys.argv[1]))
