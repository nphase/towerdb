# SPDX-License-Identifier: BUSL-1.1
"""One maximum-size, uncached, authenticated comparison on stall.sh's disposable target."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

from durable_report import check
from route_trial import measure, serve
from wide_trial import groups, key

COUNT = 2048


def media():
    devices = json.loads(subprocess.check_output(["rpc.py", "bdev_get_iostat"]))["bdevs"]
    scratch, = [d for d in devices if d["name"] == "scratch"]
    return {k: scratch[k] for k in ("bytes_read", "num_read_ops", "bytes_written", "num_write_ops")}


def run(folder):
    suite, runtime, hot, delay, arm = folder.name.split("-")
    check(suite in ("shared", "sectors512", "sectors4096"), "unknown read policy")
    sector_test = suite != "shared"
    check(runtime in ("four", "native", "idle", "seastar") and int(hot) in (0, 1, 8, 128)
          and delay in ("0", "120") and arm in ("N1", "S1", "S2", "N2"), "unknown case")
    n = 4 if runtime == "four" else 1
    ids = groups(n, COUNT)
    enabled = arm.startswith("S")
    options = ["--ring", "--ring-start-pct", "95", "--work-budgets", "--async-probes",
               "--async-reclaim", "--cache-mib", "0"]
    if runtime in ("four", "native"):
        options.extend(["--poll-us", "250"])
    if n > 1:
        options.extend(["--rotate-accept", "--adaptive-wake"])
    if enabled:
        options.append("--sector-gets" if sector_test else "--share-gets")
    cmd = ["taskset", "-c", "10,11", "./latency", "--capacity", "--windows", "--poll-workers",
           "2", "--auth", "6380", "16", "16000", "4", str(COUNT), "8192"]
    if int(hot):
        cmd.extend([hot, "90"])
    with serve(n, "--initialize", *options, seastar=runtime == "seastar", limit=4096) as (proc, client):
        base = client.info()
        check(base["keys"] == base["cache_mib"] == 0 and base["share_gets"] == (enabled and not sector_test)
              and base["sector_gets"] == (enabled and sector_test), "settings")
        initial = media()
        result = measure(folder, cmd, proc, capacity=True)
        end = media()
        info = client.info()
        check(not info["checkpoints"] and not info["storage_refusals"] and not result["status"],
              "unexpected cleaning or refusal")
        record = {k: info[k] for k in ("shards", "durability", "keys", "checkpoints", "cache_mib",
                  "read_depth", "work_budgets", "async_writes", "async_probes", "ring", "group_sets",
                  "storage_refusals", "rejected_commands", "share_gets", "commit_generations", "poll_us")}
        record["seastar"] = info.get("seastar", 0)
        if sector_test:
            record["sector_gets"] = info["sector_gets"]
        record["owners"] = []
        for i in range(n):
            prefix = f"reactor_{i}_" if n > 1 else ""
            fields = ["keys", "async_gets", "async_commits", "joined_sets", "probe_reads"]
            optional = (("get_sector_bytes", "trimmed_gets", "get_bytes_saved") if sector_test
                        else ("shared_gets", "shared_get_pages"))
            for field in optional:
                check((prefix+field in info) == enabled, "unexpected read counters")
                if enabled:
                    fields.append(field)
            record["owners"].append({k: info[prefix+k] for k in fields})
        result.update(info=record, device={k: end[k]-initial[k] for k in initial},
                      pages={k: info[k]-base[k] for k in ("pages_read", "pages_written", "commit_generations")})
        # Fresh marker bytes distinguish acknowledged writes from the
        # identical scheduled payload for each key. Kill before closing.
        for i, group in enumerate(ids):
            check(client.set(key(group[0]), bytes([i + 1])*8192), "missing marker")
        proc.kill()
        check(proc.wait(12) == -signal.SIGKILL, "expected process loss")
    with serve(n, "--ring", "--ring-start-pct", "95", limit=4096,
               seastar=runtime in ("native", "idle")) as (_, client):
        recovered = client.info()
        check(not recovered["share_gets"] and not recovered["sector_gets"] and not recovered["cache_mib"] and recovered["keys"] == COUNT
              and recovered["commit_generations"] == info["commit_generations"] + n, "cold generation")
        for i, group in enumerate(ids):
            for start in range(0, len(group), 32):
                part = group[start:start+32]
                expected = [bytes([i + 1])*8192 if k == group[0] else
                            k.to_bytes(8, "little") + b"x"*8184 for k in part]
                check(client.mget([key(k) for k in part]) == expected, "recovery mismatch")
        result.update(checked=COUNT, markers=n, reopened=recovered["commit_generations"],
                      seastar_reopen=recovered.get("seastar", 0))
    return result


if __name__ == "__main__":
    os.sched_setaffinity(0, {9})
    folder = Path(sys.argv[1])
    trial = run(folder)
    (folder/"result").write_text(json.dumps(trial)+"\n")
    print("verified", folder.name, trial["device"], flush=True)
