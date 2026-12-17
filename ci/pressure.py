# SPDX-License-Identifier: BUSL-1.1
"""Repeat the same authenticated two-second schedule at two namespace sizes."""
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
    _, mode, mix, size, _ = output.name.split("-")
    trace = mode == "trace"
    options = ["--trace-requests"] if trace else []
    cmd = ["taskset", "-c", "6-7", "./latency"]
    if trace:
        cmd.append("--trace-loopback")
    cmd.extend(["--auth", "6380", "16", "32000", "2", "4096", "8192"])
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
