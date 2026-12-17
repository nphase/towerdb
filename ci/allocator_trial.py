# SPDX-License-Identifier: BUSL-1.1
"""Compare cross-owner GET reply storage on an isolated SPDK RAM target."""
import json
import os
from pathlib import Path
import signal
import sys
import time

from durable_report import check
from route_trial import measure, serve
from wide_trial import groups, key

OWNERS = 4
POPULATION = 4608
OPTIONS = ["--rotate-accept", "--adaptive-wake", "--poll-us", "250", "--ring",
           "--ring-start-pct", "94", "--work-budgets", "--group-sets", "8",
           "--async-reclaim", "--coalesce-reclaim", "--async-probes", "--resume-gets",
           "queued", "--pace-groups", "--expiry-budget", "8", "--async-expiry"]


def memory(p):
    status = {}
    for line in Path(f"/proc/{p.pid}/status").read_text().splitlines():
        field, _, value = line.partition(":")
        if field in ("VmHWM", "VmRSS", "RssAnon", "VmSize"):
            number, unit = value.split()
            check(unit == "kB", "unknown /proc unit")
            status[field] = 1024 * int(number)
    return status


def library(p, mem):
    loaded = "libmimalloc.so" in Path(f"/proc/{p.pid}/maps").read_text()
    check(loaded == (mem == "mimalloc"), "allocator not loaded")


def footprint(path):
    _, mem, cap = path.name.split("-")
    with serve(OWNERS, "--initialize", *OPTIONS, limit=int(cap), startup=45,
               mimalloc=mem == "mimalloc") as (p, client):
        library(p, mem)
        m = client.info()
        check(m["shards"] == 4 and m["keys"] == m["cache_mib"] == 0, "fresh server")
        return dict(case=path.name, per_owner=int(cap), owners=m["shards"], allocator=mem,
                    memory=memory(p), keys=m["keys"])


def mixed(path):
    policy = None
    if path.name.startswith("prefix-"):
        _, mix, policy, rep = path.name.split("-")
        check(policy in ("fixed", "scaled") and rep in ("1", "2"), "cleaning policy")
        mem, choice = "glibc", "base"
    else:
        _, mix, mem, choice, rep = path.name.split("-")
    check(mix in ("uniform", "skew") and mem in ("glibc", "mimalloc") and
          choice in ("base", "reuse") and rep in ("1", "2", "meter", "poll1", "poll2"), "unexpected case")
    meter = rep == "meter"
    opts = ["--reuse-replies"] if choice == "reuse" else []
    if policy == "scaled":
        opts.append("--scale-reclaim")
    ids = groups(OWNERS, POPULATION)
    cmd = ["taskset", "-c", "10,11", "./latency", "--capacity", "--windows", "--poll-workers",
           "2", "--auth", "6380", "16", "16000", "12", str(POPULATION), "8192"]
    if mix == "skew":
        cmd += ["1", "90"]
    with serve(OWNERS, "--initialize", *OPTIONS, *opts, meter=meter, mimalloc=mem == "mimalloc",
               limit=2048) as (p, client):
        library(p, mem)
        before = client.info()
        check(before["keys"] == before["checkpoints"] == before["cache_mib"] == 0, "fresh server")
        check(("meter_calls" in before) == meter and
              (not meter or before["meter_mimalloc"] == int(mem == "mimalloc")), "allocator binding")
        idle = memory(p)
        result = measure(path, cmd, p, capacity=True)
        end = time.monotonic() + 8
        m = client.info()
        while any(m[f"reactor_{i}_publishing"] for i in range(OWNERS)):
            check(time.monotonic() < end, "publication did not drain")
            time.sleep(.005)
            m = client.info()
        result.update(idle=idle, loaded=memory(p), allocator=mem)
        if meter:
            result["meter"] = {k[6:]: m[k] - before[k] for k in before if
                               k.startswith("meter_") and k != "meter_mimalloc"}
        info = {k: m[k] for k in (
            "durability", "shards", "ring", "cache_mib", "keys", "checkpoints", "logical_bytes",
            "nvme_namespace_pages", "nvme_shard_pages", "reactor_inbox_depth", "rejected_commands",
            "storage_refusals", "reactor_forwarded", "reuse_replies", "pages_written", "pages_read",
            "commit_generations", "read_depth", "async_writes", "async_probes", "async_reclaim",
            "coalesce_reclaim", "group_sets", "pace_groups", "queued_commit_gets", "work_budgets",
            "adaptive_wake", "poll_us", "rotate_accept", "expiry_budget", "async_expiry", "ring_start_pct")}
        if policy:
            info["scale_reclaim"] = m["scale_reclaim"]
            check(info["scale_reclaim"] == int(policy == "scaled"), "wrong policy")
        info["owners"] = []
        for i in range(OWNERS):
            prefix = f"reactor_{i}_"
            row = {k: m[prefix+k] for k in ("cpu", "keys", "inflight", "async_gets", "ring_inline_gets", "forwarded",
                                            "async_commits", "joined_sets", "storage_refusals")}
            if policy:
                row.update({k: m[prefix+k] for k in (
                    "key_limit_refusals", "ring_limit_hits", "ring_scaled_slices", "ring_early_slices",
                    "ring_extra_slices", "ring_paced_groups", "ring_async_commits", "ring_async_extents")})
            row["accepted"] = m[prefix+"accepted"] - before[prefix+"accepted"]
            row["loans"] = m.get(prefix+"reply_loans", 0)
            info["owners"].append(row)
        check([s["keys"] for s in info["owners"]] == list(map(len, ids)), "owner population")
        check(not info["rejected_commands"] and not info["reactor_inbox_depth"], "overload")
        result["info"] = info
        for i, group in enumerate(ids):
            check(client.set(key(group[0]), bytes([i + 1])*8192), "missing marker")
        p.kill()
        check(p.wait(12) == -signal.SIGKILL, "expected process loss")
    # Recover without instrumentation, loans or a preloaded allocator.
    with serve(OWNERS, "--ring", limit=2048) as (p, client):
        library(p, "glibc")
        recovered = client.info()
        check(recovered["keys"] == POPULATION and
              recovered["commit_generations"] >= info["commit_generations"] + OWNERS,
              "lost generation")
        for i, group in enumerate(ids):
            for start in range(0, len(group), 32):
                part = group[start:start+32]
                expected = [bytes([i + 1])*8192 if k == group[0] else
                            k.to_bytes(8, "little") + b"x"*8184 for k in part]
                check(client.mget([key(k) for k in part]) == expected, "recovery mismatch")
    result.update(checked=POPULATION, markers=OWNERS, reopened=recovered["commit_generations"])
    return result


if __name__ == "__main__":
    path = Path(sys.argv[1])
    os.sched_setaffinity(0, {9})
    trial = footprint(path) if path.name.startswith("footprint-") else mixed(path)
    (path/"result").write_text(json.dumps(trial) + "\n")
    print("verified", path.name, trial.get("meter", trial.get("loaded", trial.get("memory"))), flush=True)
