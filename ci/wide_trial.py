# SPDX-License-Identifier: BUSL-1.1
"""Maximum-size records with authenticated clients and four native SPDK owners."""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import redis

from durable_report import check
from route_trial import measure, serve, shard
from wide_report import (COMMIT_SUITES, PACED_SUITES, QUEUED_SUITES, READ_SUITES, TRACED_SUITES,
                         WINDOW_SUITES, client_cpus, order, schedule, shard_pages)


def key(i):
    return i.to_bytes(8, "little") + bytes(range(248))


def groups(n, count):
    ids = [[] for _ in range(n)]
    for i in range(count):
        ids[shard(key(i), n)].append(i)
    return ids


def run(output, target=None):
    suite, width, mix, mode, _ = output.name.split("-")
    check(output.name in order(suite), "unexpected trial")
    front = suite in READ_SUITES
    dense = front or suite in ("density", "headroom", "pace", "path")
    n, count = int(width), 4608 if dense else 4096
    ids = groups(n, count)
    traced = mode == "trace" or suite in TRACED_SUITES
    ring = front or suite == "path" or mode in ("ring", "compact", "normal", "paced")
    layout = (["--ring", "--ring-start-pct", "94", "--async-reclaim", "--coalesce-reclaim"]
              if ring else ["--async-checkpoint", "--defer-mirrors", "--async-appends"])
    opts = ["--work-budgets", "--group-sets", "8", "--async-probes",
            "--poll-us", "0" if mode == "sleep" else "250", *layout]
    if mode == "adaptive" or dense:
        opts.append("--adaptive-wake")
    if mode == "paced" or suite in ("headroom", *PACED_SUITES):
        opts.append("--pace-groups")
    if mode in ("read", "clean"):
        opts += ["--resume-gets", "clean"]
    elif suite in COMMIT_SUITES:
        opts += ["--resume-gets", "queued" if mode == "queued" or suite in PACED_SUITES else "commit"]
    if traced:
        opts += ["--trace-owners", "--trace-capacity"]
    option = "--trace-capacity" if traced else "--capacity"
    cpus = client_cpus(mode)
    check(set(cpus) <= os.sched_getaffinity(0), "unavailable client CPUs")
    pacing = ["--spin-us", mode[:-2]] if suite == "margin" else []
    if suite == "dispatch":
        pacing.append("--trace-dispatch")
    rate, seconds, _ = schedule(suite, mode)
    if suite in WINDOW_SUITES:
        pacing.append("--windows-local" if suite == "watch" else "--windows")
    if mode == "poll" or suite in WINDOW_SUITES:
        pacing += ["--poll-workers", "2"]
    cmd = ["taskset", "-c", ",".join(map(str, cpus)), "./latency", option, *pacing, "--auth",
           "6380", "16", str(rate), str(seconds), str(count), "8192"]
    if mix == "hot":
        cmd += ["128", "90"]
    server = (output / "server").open("x") if traced else nullcontext(subprocess.DEVNULL)
    with server as log, serve(n, "--initialize", *opts, stdout=log) as (p, client):
        base = client.info()
        check(base["nvme_namespace_pages"] == n * base["nvme_shard_pages"] ==
              n * shard_pages(suite, mode), "unexpected namespace size before preload")
        check(base["keys"] == base["checkpoints"] == 0 and base["commit_generations"] == n,
              "fresh target")
        if suite == "watch":
            check(target is not None, "missing SPDK target pid")
        result = measure(output, cmd, p, capacity=True, watch_target=target if suite == "watch" else None)
        meta = client.info()
        # A reply can precede the end of a cleaner slice. Wait for the
        # publication counters to settle outside the timed interval.
        if dense:
            end = time.monotonic() + 10
            while any(meta[f"reactor_{i}_publishing"] for i in range(n)):
                check(time.monotonic() < end, "cleaner still publishing")
                time.sleep(.005)
                meta = client.info()
        info = {k: meta[k] for k in (
            "durability", "shards", "keys", "checkpoints", "cache_mib", "rejected_commands",
            "storage_refusals", "reactor_inbox_depth", "read_depth", "overlap_reads", "poll_us",
            "async_writes", "async_checkpoint", "defer_mirrors", "async_probes", "async_appends",
            "group_sets", "work_budgets", "nvme_namespace_pages", "nvme_shard_pages",
            "rotate_accept", "ring", "logical_bytes")}
        for k in ("pages_read", "pages_written", "commit_generations", "reactor_forwarded"):
            info[k] = meta[k] - base[k]
        fields = ["cpu", "keys", "inflight", "async_commits", "async_gets", "forwarded",
                  "joined_sets", "probe_reads", "storage_refusals"]
        if suite in ("hold", "spread", *QUEUED_SUITES):
            result["client_cpus"] = cpus
        if suite in QUEUED_SUITES:
            info["queued_commit_gets"] = meta["queued_commit_gets"]
            if info["queued_commit_gets"]:
                fields.append("ring_queued_commit_gets")
        if suite in COMMIT_SUITES:
            info["commit_gets"] = meta["commit_gets"]
            if info["commit_gets"]:
                fields.append("ring_before_clean_gets")
        if front:
            info["resume_gets"] = meta["resume_gets"]
            if info["resume_gets"]:
                fields.append("ring_resumed_gets")
        if front or suite in ("pace", "path"):
            info["pace_groups"] = meta["pace_groups"]
            if info["pace_groups"]:
                fields.append("ring_paced_groups")
        if ring:
            for k in ("ring_start_pct", "async_reclaim", "coalesce_reclaim"):
                info[k] = meta[k]
            fields += ["ring_async_commits", "ring_async_extents", "ring_async_writes",
                       "ring_gets_completed", "ring_inline_gets"]
        else:
            fields.append("append_extents")
        info["owners"] = [{k: meta[f"reactor_{i}_{k}"] for k in fields} for i in range(n)]
        if suite == "wake" or dense:
            info["adaptive_wake"] = meta["adaptive_wake"]
            if info["adaptive_wake"]:
                for i, owner in enumerate(info["owners"]):
                    owner["pipe_signals"] = meta[f"reactor_{i}_pipe_signals"]
        check([s["keys"] for s in info["owners"]] == list(map(len, ids)), "per-owner populations")
        check(not info["rejected_commands"] and not info["reactor_inbox_depth"], "overload")
        # Distinguish the last durable publication on each owner from the fixed
        # payload used for timing. Traced runs must drain to emit the log.
        marker_refusals = 0
        for i, group in enumerate(ids):
            end = time.monotonic() + 5
            while True:
                try:
                    check(client.set(key(group[0]), bytes([i + 1])*8192), "marker SET")
                    break
                except redis.ResponseError as exc:
                    if (not dense or str(exc) != "storage capacity reached" or
                            time.monotonic() >= end):
                        raise
                    marker_refusals += 1
                    time.sleep(.001)
        if dense:
            result["marker_refusals"] = marker_refusals
        if not traced:
            p.kill()
            check(p.wait(10) == -signal.SIGKILL, "expected process loss")
    if front or suite == "path":
        result["exit"] = p.returncode
        check(p.returncode == (0 if traced else -signal.SIGKILL), "shutdown")
    with serve(n, *(["--ring"] if ring else [])) as (_, client):
        recovered = client.info()
        check(recovered["keys"] == count and
              recovered["commit_generations"] >= meta["commit_generations"]+n, "lost generation")
        for i, group in enumerate(ids):
            for start in range(0, len(group), 32):
                part = group[start:start+32]
                expected = [bytes([i + 1])*8192 if k == group[0] else
                            k.to_bytes(8, "little") + b"x"*8184 for k in part]
                check(client.mget([key(k) for k in part]) == expected, "recovery value mismatch")
    result.update(checked=count, markers=n, info=info, reopened=recovered["commit_generations"])
    (output / "result").write_text(json.dumps(result) + "\n")
    print(output.name, "recovered", count, "keys", info["storage_refusals"], "refused", flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else None)
