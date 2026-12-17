# SPDX-License-Identifier: BUSL-1.1
"""Check both ends of the routed ID space on a fresh RAM namespace or controller set."""
import json
from pathlib import Path
import signal
import subprocess
import sys
import time
from dataclasses import dataclass

import redis
from route_capacity import LIMIT, parse, plan
from route_trial import serve, shard
from runtime_trial import TRANSPORT
from durable_report import check

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from live_capacity import load_range, verify_range

OWNERS = 4


@dataclass(frozen=True)
class Geometry:
    pages: int
    members: int

    @property
    def keys(self):
        return (self.pages - 8) // 4


def boundary(high, geometry):
    # Find the longest prefix or suffix before a single owner runs out of
    # index slots. Check the independent hash with the production scanner.
    counts = [0] * OWNERS
    for n in range(OWNERS * geometry.keys + 1):
        i = LIMIT - 1 - n if high else n
        owner = shard(i.to_bytes(8, "little"), OWNERS)
        if counts[owner] == geometry.keys:
            first = LIMIT - n if high else 0
            raw = subprocess.check_output(["./route_counts", str(first), str(n), "4"])
            row = parse(raw)
            layout = plan(row["bins"], OWNERS)
            check(layout["counts"] == counts and layout["pages"] == geometry.pages, "routing mismatch")
            return first, n, counts, i, owner
        counts[owner] += 1
    raise AssertionError("no boundary")


def snapshot(client, counts, failures, geometry):
    info = client.info()
    totals = [info[f"reactor_{i}_keys"] for i in range(OWNERS)]
    check(info["keys"] == sum(counts) and totals == counts and info["ring"] == 1 and
          info["ring_start_pct"] == 75 and info["nvme_shard_pages"] == geometry.pages and
          info.get("nvme_set_members", 1) == geometry.members and
          info["nvme_namespace_pages"] * geometry.members == OWNERS * geometry.pages and
          info["checkpoints"] == 0 and
          info["storage_refusals"] == info["key_limit_refusals"] == failures, "server totals")
    return dict(keys=totals, refusals=failures, pages_written=info["pages_written"],
                checkpoints=info["checkpoints"], generations=info["commit_generations"])


def run(folder):
    multi = folder.name.startswith("live-set-")
    geometry = Geometry(262144, 4) if multi else Geometry(32768, 1)
    target = None
    if multi:
        target = folder / "set"
        rows = ["tcp 0123456789abcdef0123456789abcdef 4 4\n", f"TOWER0001\t{TRANSPORT}\n"]
        for i in range(2, 5):
            rows.append(f"TOWER000{i}\t{TRANSPORT}.{i}\n")
        target.write_text("".join(rows))
    first, count, counts, extra, owner = boundary(folder.name.endswith("-high"), geometry)
    witness = folder / "witness"
    key = extra.to_bytes(8, "little")
    print("loading", first, count, counts, flush=True)
    with serve(OWNERS, "--initialize", "--ring", limit=geometry.keys, nvme_set=target, startup=120) as (server, client):
        load = load_range(client, witness, first, count, OWNERS)
        snapshot(client, counts, 0, geometry)
        try:
            client.set(key, bytes(8192), nx=True)
        except redis.ResponseError as exc:
            check("capacity" in str(exc), "unexpected refusal")
        else:
            raise ValueError("admitted excess key")
        before = snapshot(client, counts, 1, geometry)
        server.kill()
        check(server.wait(12) == -signal.SIGKILL, "expected process loss")
    begin = time.monotonic_ns()
    with serve(OWNERS, "--ring", limit=geometry.keys, nvme_set=target, startup=120) as (_, client):
        reopen = time.monotonic_ns() - begin
        verify = verify_range(client, witness, OWNERS)
        check(client.get(key) is None, "refused key survived")
        after = snapshot(client, counts, 0, geometry)
    check(before["generations"] == after["generations"], "generation changed")
    result = dict(load=load, verify=verify, refused_id=extra, full_owner=owner, before=before,
                  after=after, reopen_ns=reopen, pages_per_owner=geometry.pages, keys_per_owner=geometry.keys)
    if multi:
        stats = json.loads(subprocess.check_output(["rpc.py", "bdev_get_iostat"]))["bdevs"]
        media = {s["name"]: s["bytes_written"] for s in stats}
        names = ["scratch", "disk2", "disk3", "disk4"]
        writes = [media[name] for name in names]
        check(writes == [(4 * n + 1) * 4096 for n in counts], "per-controller writes")
        result["controller_bytes"] = writes
    print(json.dumps(result), flush=True)
    (folder / "result").write_text(json.dumps(result) + "\n")


if __name__ == "__main__":
    run(Path(sys.argv[1]))
