# SPDX-License-Identifier: BUSL-1.1
"""One authenticated multicore trial on the disposable target created by stall.sh."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from spdk_group import env, serve, shard, ticks
from durable_report import check


def run(output):
    suite, width, mix, mode, variant, _ = output.name.split("-")
    cores = variant if suite == "route" else "2"
    rotate = ["--rotate-accept"] if variant == "rotate" else []
    n = int(width)
    trace = ["--trace-owners"] if mode == "trace" else []
    cpus = {"2": "10-11", "4": "3,5,10-11"}[cores]
    count = 4096
    groups = [[] for _ in range(n)]
    for i in range(count):
        groups[shard(f"bench:{i}".encode(), n)].append(i)
    cmd = ["taskset", "-c", cpus, "./latency", *trace, "--auth",
           "6380", "16", "32000", "6", str(count), "8192"]
    if mix == "hot":
        cmd.extend(["128", "90"])
    with (output / "server").open("x") as log, serve(
        n, "--initialize", "--async-checkpoint", "--defer-mirrors",
        "--work-budgets", "--group-sets", "8", *trace, *rotate, stdout=log
    ) as (p, client):
        base = client.info()
        check(not base["keys"] and not base["checkpoints"], "fresh target")
        begin, cpu = time.monotonic_ns(), ticks(p)
        with (output / "client").open("x") as out:
            subprocess.run(cmd, env=env, stdout=out, check=True, timeout=90)
        elapsed = time.monotonic_ns() - begin
        cpu = ticks(p) - cpu
        meta = client.info()
        info = {k: meta[k] for k in ("durability", "shards", "keys", "checkpoints", "cache_mib",
                "rejected_commands", "reactor_inbox_depth", "read_depth", "overlap_reads",
                "async_writes", "async_checkpoint", "defer_mirrors", "group_sets", "work_budgets")}
        for k in ("pages_read", "pages_written", "commit_generations", "reactor_forwarded"):
            info[k] = meta[k] - base[k]
        info["owners"] = [{k: meta[f"reactor_{i}_{k}"] for k in
                           ("cpu", "keys", "inflight", "async_commits", "async_gets", "forwarded")}
                          for i in range(n)]
        if suite == "accept":
            info["rotate_accept"] = meta["rotate_accept"]
            info["accepted"] = [meta[f"reactor_{i}_accepted"] - base[f"reactor_{i}_accepted"]
                                for i in range(n)]
            check(sum(info["accepted"]) == 17, "expected preload and 16 client connections")
            check(info["rotate_accept"] == int(bool(rotate)), "listener policy")
            if rotate:
                check(max(info["accepted"]) - min(info["accepted"]) == 1, "uneven rotation")
        check(meta["keys"] == count and not meta["rejected_commands"], "wrong command totals")
        check([s["keys"] for s in info["owners"]] == list(map(len, groups)), "shard populations")
        for i, ids in enumerate(groups):
            check(client.set(f"bench:{ids[0]}", bytes([i]) * 8192), "marker SET")
    # Graceful shutdown drains the trace after all owners join. Reopen using
    # a new process without tracing, checkpoint overlap or grouped writes.
    with serve(n) as (_, client):
        check(client.dbsize() == count, "recovered count")
        for i, ids in enumerate(groups):
            for start in range(0, len(ids), 32):
                part = ids[start:start + 32]
                expected = [bytes([i]) * 8192 if k == ids[0] else
                            k.to_bytes(8, "little") + b"x" * 8184 for k in part]
                check(client.mget([f"bench:{k}" for k in part]) == expected, "recovered values")
    result = dict(case=output.name, checked=count, ticks=cpu, hz=os.sysconf("SC_CLK_TCK"),
                  elapsed_ns=elapsed, info=info)
    (output / "result").write_text(json.dumps(result) + "\n")
    print(output.name, "recovered", count, "keys", flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
