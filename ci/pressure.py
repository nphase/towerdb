# SPDX-License-Identifier: BUSL-1.1
"""Repeat authenticated schedules on fresh RAM targets with mandatory recovery."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

from durable_report import check
from runtime_trial import FIELDS, serve, ticks, verify


def run(output):
    kind, mode, mix, size, *variant = output.name.split("-")
    asynchronous = kind in ("mirror", "sparse") or (kind == "copy" and variant[0] == "async")
    deferred = kind == "sparse" or (kind == "mirror" and variant[0] == "defer")
    skip = kind == "sparse" and variant[0] == "skip"
    trace = mode == "trace"
    options = ["--trace-requests"] if trace else []
    if asynchronous:
        options.append("--async-checkpoint")
    if deferred:
        options.append("--defer-mirrors")
    if skip:
        options.append("--skip-empty")
    cmd = ["taskset", "-c", "6-7", "./latency"]
    if trace:
        cmd.append("--trace-loopback")
    rate, seconds = {"steady": (4500, 8), "long": (32000, 12),
                     "cost": (32000, 4)}.get(mode, (32000, 2))
    cmd.extend(["--auth", "6380", "16", str(rate), str(seconds), "4096", "8192"])
    if mix == "hot":
        cmd.extend(["128", "90"])
    env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
    with (output / "server").open("w") as log, serve("native", env, True, options, stdout=log) as (db, client):
        base = client.info()
        check(base["keys"] == 0 and not base["checkpoints"], "fresh target")
        begin, t0 = time.monotonic_ns(), ticks(db)
        with (output / "client").open("w") as dest:
            subprocess.run(cmd, env=env, stdout=dest, check=True, timeout=60)
        elapsed = time.monotonic_ns() - begin
        cpu = ticks(db) - t0
        check(os.sched_getaffinity(db.pid) == {0}, "server moved")
        info = client.info()
        fields = {k: info[k] for k in (*FIELDS, "work_budgets", "async_read_full")}
        if kind in ("copy", "mirror", "sparse"):
            for k in ("async_checkpoint", "checkpoint_reads", "checkpoint_changed_slots",
                      "checkpoint_read_peak", "checkpoint_read_pending", "checkpoint_read_yields"):
                fields[k] = info[k]
            check(info["async_checkpoint"] == int(asynchronous), "checkpoint mode")
            check(bool(info["checkpoint_reads"]) == (asynchronous and size == "clean"), "source I/O")
        if kind == "sparse":
            for k in ("skip_empty", "checkpoint_skipped_slots"):
                fields[k] = info[k]
            check(info["skip_empty"] == int(skip), "empty slot policy")
        if kind in ("mirror", "sparse"):
            fields["defer_mirrors"] = info["defer_mirrors"]
            fields["checkpoint_deferred_records"] = info["checkpoint_deferred_records"]
            check(info["defer_mirrors"] == int(deferred), "mirroring mode")
            check(bool(info["checkpoint_deferred_records"]) == deferred, "deferred records")
        if mode == "cost" or kind in ("mirror", "sparse"):
            for k in ("bank_pages", "active_pages", "copied_records", "mirrored_records", "shadow_pages",
                      "aborts", "retired_pages", "published_pages", "min_free_pages"):
                fields["checkpoint_" + k] = info["checkpoint_" + k]
        for k in ("commit_generations", "pages_written", "pages_read", "cache_page_hits", "cache_page_misses"):
            fields[k] -= base[k]
        check(info["keys"] == 4096 and not info["rejected_commands"], "server totals")
        check((info["checkpoints"] > 0) == (size == "clean"), "checkpoint control")
    with serve("native", env, False) as (_, client):
        verify(client, 4096)
    result = dict(case=output.name, checked=4096, ticks=cpu, hz=os.sysconf("SC_CLK_TCK"),
                  elapsed_ns=elapsed, info=fields)
    (output / "result").write_text(json.dumps(result) + "\n")
    print(output.name, "verified", info["checkpoints"], "switches", flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
