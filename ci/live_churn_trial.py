# SPDX-License-Identifier: BUSL-1.1
"""One checkpointed population, timed updates and a full scan after losing both processes."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

from allocator_trial import OPTIONS
from durable_report import check
from resume_capacity import HOST, LOADER, OWNERS, certificates, env, four_controllers, kill, serve, target
from route_capacity import LIMIT, parse, plan


def run(root, output, count, seconds, rate, reopen_pct):
    first = LIMIT - count
    routes = root/"routes.json"
    routes.write_bytes(subprocess.check_output(["./route_counts", str(first), str(count), "4"]))
    layout = plan(parse(routes.read_bytes())["bins"], OWNERS)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(OWNERS)}
    pages = layout["pages"] + 256
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, pages * 4096)
    certificates(root)
    opts = dict(startup=300, limit=layout["peak"], nvme_set=four_controllers(root), mtls=(HOST, root))
    flags = list(OPTIONS)
    flags[flags.index("--ring-start-pct")+1] = "75"
    flags += ["--scale-reclaim", "--pack-reclaim"]
    witness = root/"fixture.db"
    log = output/"stream.txt"
    host = [HOST, "6502", root]
    tool = LOADER.with_name("live_churn.py")

    def invoke(*args):
        return json.loads(subprocess.check_output(
            ["taskset", "-c", "10,11", sys.executable, "-B", *args], env=env, timeout=1800))

    with target(root, images, 0) as counters:
        with serve(OWNERS, "--initialize", *flags, **opts) as (proc, client):
            loaded = invoke(LOADER, "load", witness, *host, "--first", str(first), "--count", str(count),
                            "--checkpoint-keys", "4096", "--msetnx", "--routes", routes)
            check(loaded["written"] == count and loaded["routing"]["observed_keys"] == layout["counts"]
                  and client.info()["checkpoints"] == 0, "load crossed cleaning trigger")
            print("loaded", count, layout["counts"], flush=True)
            result = invoke(tool, "run", witness, log, *host, "--rate", str(rate), "--seconds", str(seconds),
                            "--ttl-ms", "100", "--latency", "./latency")
            info = client.info()
            check(info["storage_refusals"] == 0 and info["cache_mib"] == 0, "refusal or cached values")
            kill(proc)
        written = counters()["bytes_written"]
    print("reopening", flush=True)
    with target(root, images, 1) as counters:
        start = time.monotonic_ns()
        with serve(OWNERS, "--ring", "--ring-start-pct", str(reopen_pct), **opts) as (proc, client):
            reopen = time.monotonic_ns() - start
            recovered = invoke(tool, "verify", witness, log, *host, "--workers", "4")
            check(recovered["checked"] == count and recovered["digest"] == result["digest"]
                  and recovered["commands"] == seconds * rate, "incomplete recovery")
            recovery_writes = counters()["bytes_written"]
            kill(proc)
    row = dict(load=loaded, recovered=recovered, reopen_ns=reopen, controller_bytes=written,
               recovery_bytes=recovery_writes, pages_per_owner=pages,
               before={k: info[k] for k in ("commit_generations", "keys", "checkpoints", "pages_written",
                                             "pages_read", "storage_refusals", "cache_mib")})
    (output/"verified.json").write_text(json.dumps(row, sort_keys=True) + "\n")
    print(json.dumps(row, sort_keys=True), flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--count", type=int, default=16000)
    cli.add_argument("--seconds", type=int, default=60)
    cli.add_argument("--rate", type=int, default=3000)
    cli.add_argument("--reopen-pct", type=int, choices=[75, 95], default=75)
    args = cli.parse_args()
    check(20 <= args.count <= 1000000 and args.count % 20 == 0, "invalid fixture size")
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), args.output, args.count, args.seconds, args.rate, args.reopen_pct)
