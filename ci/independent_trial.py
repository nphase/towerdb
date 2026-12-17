# SPDX-License-Identifier: BUSL-1.1
"""Scheduled reads on immutable keys during versioned durable overwrites."""
import json
import os
from pathlib import Path
import signal
import sys

from route_trial import measure, serve
from durable_report import check
from prefix_burst import FIELDS, cleaning
from wide_trial import key

COUNT = 1716
METRICS = FIELDS + ("async_gets", "ring_inline_gets", "ring_gets_during_reclaim",
                    "ring_gets_completed", "ring_queued_commit_gets", "read_depth",
                    "async_writes", "async_probes", "coalesce_reclaim", "work_budgets",
                    "queued_commit_gets", "pages_read", "ring_scanned_extents",
                    "ring_extents", "checkpoint_bank_pages", "checkpoint_active_pages")


def expected(i, versions):
    k, v = (256, 8192) if i < 16 else ((8, 1024), (64, 4096), (256, 8192))[(i - 16) % 3]
    version = versions[f"k{i}"] if i < 16 else 0
    return key(i)[:k], i.to_bytes(8, "little") + version.to_bytes(8, "little") + b"x" * (v-16)


def run(path):
    _, _, runtime, policy, rate, rep = path.name.split("-")
    check(runtime in ("native", "seastar") and rate in ("4000", "16000") and
          rep in ("1", "2"), "unexpected case")
    options = cleaning(policy)
    cmd = ["taskset", "-c", "10,11", "./latency", "--mixed-records", "--windows-local",
           "--poll-workers", "2", "--auth", "6380", "20", rate, "12", str(COUNT)]
    with serve(1, "--initialize", *options, limit=2048, seastar=runtime == "seastar") as (p, client):
        base = client.info()
        check(base["keys"] == base["checkpoints"] == 0 and base["commit_generations"] == 1,
              "fresh target")
        result = measure(path, cmd, p, capacity=True)
        m = client.info()
        result.update(info={k: m[k] for k in METRICS}, seastar=m.get("seastar", 0))
        if policy in ("single", "packed"):
            result["info"].update(pack_reclaim=m["pack_reclaim"],
                                  ring_packed_pages_saved=m.get("ring_packed_pages_saved", 0))
        p.kill()
        check(p.wait(12) == -signal.SIGKILL, "expected process loss")
    line, = [l for l in (path / "client").read_text().splitlines() if l.startswith("VERSIONS ")]
    versions = {k: int(v) for k, v in (f.split("=") for f in line.split()[1:])}
    with serve(1, "--ring", limit=2048) as (_, client):
        after = client.info()
        check(after["keys"] == COUNT and not after["scale_reclaim"], "recovery layout")
        for start in range(0, COUNT, 32):
            keys, data = zip(*(expected(i, versions) for i in range(start, min(start+32, COUNT))))
            check(client.mget(list(keys)) == list(data), "wrong version after restart")
        result.update(checked=COUNT, reopened=after["commit_generations"],
                      recovered_extents=after["ring_extents"])
    return result


if __name__ == "__main__":
    path = Path(sys.argv[1])
    os.sched_setaffinity(0, {9})
    result = run(path)
    (path / "result").write_text(json.dumps(result) + "\n")
    print("verified", path.name, result["info"]["storage_refusals"], "refused,",
          result["checked"], "recovered", flush=True)
