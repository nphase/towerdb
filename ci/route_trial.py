# SPDX-License-Identifier: BUSL-1.1
"""One authenticated multicore trial on the disposable target created by stall.sh."""
from functools import partial
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import tempfile
import time

import redis

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from spdk_group import env, serve, shard, ticks
from durable_report import check
from network_trial import process, wait_port


def measure(output, cmd, p, *, capacity=False, watch_target=None, timeout=90,
            socket_fd=None, poll_readiness=False, worker_fd=None, timing_fd=None, gap_fd=None):
    def cpu():
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        return round((usage.ru_utime + usage.ru_stime) * 1e9)
    begin, server, client = time.monotonic_ns(), ticks(p), cpu()
    with (output / "client").open("x") as out:
        if gap_fd is not None:
            check(socket_fd is worker_fd is timing_fd is watch_target is None and not poll_readiness
                  and "./latency_scratch" in cmd and "--windows-gaps" in cmd and "--trace-requests" in cmd,
                  "expected a traced polling client")
            settings = dict(env, TOWER_SCRATCH_GAPS_FD=str(gap_fd))
            proc = subprocess.run(cmd, env=settings, stdout=out, timeout=timeout, pass_fds=(gap_fd,))
        elif timing_fd is not None:
            check(socket_fd is watch_target is None and "--cycle-timing-fd" in cmd, "wrong timing client")
            proc = subprocess.run(cmd, env=env, stdout=out, timeout=timeout, pass_fds=(timing_fd,))
        elif socket_fd is not None:
            check(watch_target is None and "./latency_scratch" in cmd, "scratch client required")
            settings = dict(env, TOWER_SCRATCH_SOCKET_FD=str(socket_fd))
            settings.pop("TOWER_SCRATCH_POLL", None)
            settings.pop("TOWER_SCRATCH_WORKER_FD", None)
            if worker_fd is not None:
                settings["TOWER_SCRATCH_WORKER_FD"] = str(worker_fd)
            if poll_readiness:
                settings["TOWER_SCRATCH_POLL"] = "1"
            descriptors = (socket_fd,) if worker_fd is None else (socket_fd, worker_fd)
            proc = subprocess.run(cmd, env=settings, stdout=out, timeout=timeout, pass_fds=descriptors)
        elif watch_target is not None:
            from watch_trial import watch
            proc = watch(cmd, env, out, p.pid, watch_target)
        else:
            proc = subprocess.run(cmd, env=env, stdout=out, timeout=timeout)
        if proc.returncode and not (capacity and proc.returncode == 3):
            raise subprocess.CalledProcessError(proc.returncode, cmd)
    result = dict(case=output.name, elapsed_ns=time.monotonic_ns() - begin, ticks=ticks(p) - server,
                  hz=os.sysconf("SC_CLK_TCK"), client_cpu_ns=cpu() - client)
    if capacity:
        result["status"] = proc.returncode
    return result


def control(output, cmd):
    # Keep the SPDK target running on CPU 1 in both arms. Redis never uses it.
    with tempfile.TemporaryDirectory() as d, (output / "server").open("x") as log:
        config = Path(d) / "control.conf"
        config.write_text('bind 127.0.0.1\nport 6380\nsave ""\nappendonly no\ndir ' + d +
                          '\nrequirepass ' + env["TOWER_PASSWORD"] + '\n')
        with process(["taskset", "-c", "2", "redis-server", str(config)], stdout=log) as p:
            wait_port("127.0.0.1", 6380, 10, p)
            with redis.Redis(port=6380, host="127.0.0.1", password=env["TOWER_PASSWORD"],
                             socket_timeout=12) as peer:
                check(peer.dbsize() == 0 and os.sched_getaffinity(p.pid) == {2}, "Redis startup")
                result = measure(output, cmd, p)
                meta = peer.info()
                commands = peer.info("commandstats")
                result["info"] = dict(redis=meta["redis_version"], keys=peer.dbsize(),
                                      errors=meta["total_error_replies"], cpu=2,
                                      gets=commands["cmdstat_get"]["calls"],
                                      sets=commands["cmdstat_set"]["calls"],
                                      aof=meta["aof_enabled"], saves=meta["rdb_saves"])
                for start in range(0, 4096, 32):
                    ids = range(start, start + 32)
                    check(peer.mget([f"bench:{k}" for k in ids]) ==
                          [k.to_bytes(8, "little") + b"x" * 8184 for k in ids], "control values")
                result["checked"] = 4096
    (output / "result").write_text(json.dumps(result) + "\n")
    print(output.name, "checked Redis memory", flush=True)


def run(output):
    suite, width, mix, mode, variant, _ = output.name.split("-")
    cores = variant if suite == "route" else "2"
    rotate = ["--rotate-accept"] if variant == "rotate" else []
    n = int(width)
    trace = ["--trace-owners"] if mode == "trace" else []
    client_trace = trace
    probes = ["--async-probes"] if suite in ("probe", "contend") else []
    fixture = serve
    if suite == "contend":
        from contention import contend
        fixture = partial(contend, output, variant, serve)
        probes.append("--async-appends")
    if suite in ("work", "sync", "probe") and trace:
        trace = [*trace, "--trace-work"]
    if suite == "pause" and trace:
        client_trace = ["--trace-client" if variant == "redis" else "--trace-owners",
                        "--pause-us", "5000"]
        trace = [*trace, "--trace-cpu"]
    cpus = {"2": "10-11", "4": "3,5,10-11"}[cores]
    count = 4096
    groups = [[] for _ in range(n)]
    for i in range(count):
        groups[shard(f"bench:{i}".encode(), n)].append(i)
    cmd = ["taskset", "-c", cpus, "./latency", *client_trace, "--auth",
           "6380", "16", "32000", "6", str(count), "8192"]
    if mix == "hot":
        cmd.extend(["128", "90"])
    if variant == "redis":
        return control(output, cmd)
    with (output / "server").open("x") as log, fixture(
        n, "--initialize", "--async-checkpoint", "--defer-mirrors",
        "--work-budgets", "--group-sets", "8", *trace, *rotate, *probes, stdout=log
    ) as (p, client):
        base = client.info()
        check(not base["keys"] and not base["checkpoints"], "fresh target")
        result = measure(output, cmd, p)
        meta = client.info()
        info = {k: meta[k] for k in ("durability", "shards", "keys", "checkpoints", "cache_mib",
                "rejected_commands", "reactor_inbox_depth", "read_depth", "overlap_reads",
                "async_writes", "async_checkpoint", "defer_mirrors", "group_sets", "work_budgets")}
        for k in ("pages_read", "pages_written", "commit_generations", "reactor_forwarded"):
            info[k] = meta[k] - base[k]
        info["owners"] = [{k: meta[f"reactor_{i}_{k}"] for k in
                           ("cpu", "keys", "inflight", "async_commits", "async_gets", "forwarded")}
                          for i in range(n)]
        if suite == "contend":
            info["async_appends"] = meta["async_appends"]
            info["storage_refusals"] = meta["storage_refusals"]
            info["rotate_accept"] = meta["rotate_accept"]
            for i, owner in enumerate(info["owners"]):
                owner["append_extents"] = meta[f"reactor_{i}_append_extents"]
        if suite in ("sync", "probe", "contend"):
            info["async_probes"] = meta["async_probes"]
            for i, owner in enumerate(info["owners"]):
                for key in ("probe_reads", "gets_during_probe", "joined_sets"):
                    owner[key] = meta[f"reactor_{i}_{key}"]
        if suite in ("accept", "pause", "work", "sync", "probe"):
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
    if suite == "contend":
        result["shutdown"] = json.loads((output / "shutdown").read_text())
    with serve(n) as (_, client):
        check(client.dbsize() == count, "recovered count")
        for i, ids in enumerate(groups):
            for start in range(0, len(ids), 32):
                part = ids[start:start + 32]
                expected = [bytes([i]) * 8192 if k == ids[0] else
                            k.to_bytes(8, "little") + b"x" * 8184 for k in part]
                check(client.mget([f"bench:{k}" for k in part]) == expected, "recovered values")
    result.update(checked=count, info=info)
    (output / "result").write_text(json.dumps(result) + "\n")
    print(output.name, "recovered", count, "keys", flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
