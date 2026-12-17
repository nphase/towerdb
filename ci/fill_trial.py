# SPDX-License-Identifier: BUSL-1.1
"""Sustain maximum-sized records through many switches on the disposable RAM target."""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from spdk_group import env, serve, ticks
from durable_report import check


def run(output):
    kind, live, mix, mode, _ = output.name.split("-")
    count = int(live)
    traced = kind in ("mark", "tick", "pair") or (kind == "span" and mode == "trace")
    circular = kind in ("size", "gate", "flow", "span", "tick", "fuse", "pair") or (kind in ("ring", "peak") and mode == "fifo")
    rate, seconds = ("32000", "6") if kind == "peak" else ("16000", "12")
    option = "--trace-capacity" if traced else "--capacity"
    command = ["taskset", "-c", "10-11", "./latency", option, "--auth",
               "6380", "16", rate, seconds, live, "8192"]
    if mix == "hot":
        command += ["128", "90"]
    extra = ["--defer-mirrors"] if mode == "defer" else []
    if kind in ("scan", "mark"):
        extra = ["--defer-mirrors"]
        if mode == "skip":
            extra.append("--skip-empty")
    if kind in ("ring", "peak") and not circular:
        extra = ["--defer-mirrors"]
    if kind in ("flow", "span", "tick", "fuse", "pair"):
        extra = ["--ring-start-pct", "94"]
        if mode == "async" or kind in ("span", "tick", "fuse", "pair"):
            extra.append("--async-reclaim")
        if mode == "join":
            extra.append("--coalesce-reclaim")
    if kind == "gate":
        extra = ["--ring-start-pct", mode]
    if kind == "dest":
        extra = ["--defer-mirrors"]
        if mode == "async":
            extra.append("--async-appends")
    if kind == "step":
        extra = ["--defer-mirrors", "--checkpoint-step-pct", mode]
    if traced:
        extra.append(option)
        if mode in ("trace", "cpu"):
            extra.append("--trace-reclaim-cpu")
    server_log = (output / "server").open("x") if traced else nullcontext(subprocess.DEVNULL)
    storage = "--ring" if circular else "--async-checkpoint"
    with server_log as stream, serve(1, "--initialize", storage, "--work-budgets",
                              *extra, stdout=stream) as (p, client):
        base = client.info()
        check(not base["keys"] and not base["checkpoints"], "fresh target")
        begin, cpu = time.monotonic_ns(), ticks(p)
        with (output / "client").open("x") as log:
            result = subprocess.run(command, env=env, stdout=log, timeout=100)
        check(result.returncode in (0, 3), "unverified response or client failure")
        cpu = ticks(p) - cpu
        elapsed = time.monotonic_ns() - begin
        info = client.info()
        check(info["keys"] == count and os.sched_getaffinity(p.pid) == {2}, "population or affinity")
        fields = {k: info[k] for k in ("durability", "keys", "checkpoints", "cache_mib",
                  "rejected_commands", "read_depth", "async_gets", "async_commits",
                  "async_checkpoint", "defer_mirrors", "async_writes", "async_probes",
                  "group_sets", "skip_empty", "work_budgets", "reactor_queue_depth")}
        for k in ("pages_read", "pages_written", "logical_bytes", "commit_generations"):
            fields[k] = info[k] - base[k]
        if kind == "dest":
            for k in ("async_appends", "append_batches", "append_extents", "append_peak",
                      "gets_during_append"):
                fields[k] = info[k]
        if kind in ("span", "tick", "fuse", "pair"):
            fields["trace_reclaim_cpu"] = info["trace_reclaim_cpu"]
        if kind in ("fuse", "pair"):
            fields["coalesce_reclaim"] = info["coalesce_reclaim"]
        if kind in ("flow", "span", "tick", "fuse", "pair"):
            fields["async_reclaim"] = info["async_reclaim"]
        if kind in ("ring", "peak", "size", "gate", "flow", "span", "tick", "fuse", "pair"):
            fields.update((k, v) for k, v in info.items() if k.startswith("ring"))
        if "storage_refusals" in info:
            fields["storage_refusals"] = info["storage_refusals"]
        fields.update((k, v) for k, v in info.items() if k.startswith("checkpoint_"))
        # Request logs are emitted after the reactor has stopped. Retain the
        # abrupt process-loss check on all the matching untraced controls.
        if not traced:
            p.kill()
            check(p.wait(10) == -signal.SIGKILL, "expected process loss")
    reopen = ["--ring"] if circular else []
    if kind in ("gate", "flow", "span", "tick", "fuse", "pair"):
        reopen += [flag for flag in extra if not flag.startswith("--trace")]
    with serve(1, *reopen) as (_, client):
        recovered = client.info()
        check(recovered["keys"] == count and
              recovered["commit_generations"] >= info["commit_generations"], "lost generation")
        for start in range(0, count, 32):
            ids = range(start, min(start + 32, count))
            keys = [k.to_bytes(8, "little") + bytes(range(248)) for k in ids]
            expected = [k.to_bytes(8, "little") + b"x"*8184 for k in ids]
            check(client.mget(keys) == expected, "recovery value mismatch")
    record = dict(case=output.name, info=fields, checked=count, status=result.returncode, ticks=cpu,
                  hz=os.sysconf("SC_CLK_TCK"), elapsed_ns=elapsed,
                  last_epoch=info["commit_generations"], reopened=recovered["commit_generations"])
    (output / "result").write_text(json.dumps(record) + "\n")
    print(output.name, "reopened", count, "keys", info["checkpoints"], "switches",
          info["checkpoint_aborts"], "aborts", "client status", result.returncode, flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
