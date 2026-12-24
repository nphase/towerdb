# SPDX-License-Identifier: BUSL-1.1
"""Conditional loads on temporary file-backed SPDK targets in an isolated Linux VM."""
import hashlib
import json
import os
from dataclasses import replace
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import uuid

from durable_report import check
from insert_report import COUNT, ORDER, STEP, WORKERS, report
from resume_capacity import (HOST, LOADER, Geometry, OWNERS, certificates, env, four_controllers,
                             kill, mset_counters, serve, snapshot, target)
from route_capacity import LIMIT, parse, plan
import capacity_journal as progress


def run(root, mode, state, counts, *, combine=None, pages=32768, pollers=None):
    geometry = Geometry(pages, OWNERS)
    check(max(counts) <= geometry.keys, "load will exceed the clean range")
    if combine is not None:
        check(mode == "MSETNX" and pollers in (1, 4), "expected a measured conditional load")
    images = {root / f"controller{i}": uuid.uuid4() for i in range(OWNERS)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, geometry.pages * 4096)
    journal = root / "capacity.db"
    with progress.journal(journal, create=True) as db:
        progress.save(db, state)
    certificates(root)
    opts = dict(startup=120, limit=geometry.keys, nvme_set=four_controllers(root), mtls=(HOST, root))
    row = dict(mode=mode, population=state.digest().hex(), pages=geometry.pages,
               images=hashlib.sha256(b"".join(u.bytes for u in images.values())).hexdigest(),
               binary=hashlib.sha256(Path("./towerd").read_bytes()).hexdigest())
    for epoch, label in enumerate(("load", "verify")):
        print(mode, label, file=sys.stderr, flush=True)
        args = ["--initialize"] if not epoch else []
        if combine and not epoch:
            args.append("--coalesce-mset")
        with target(root, images, epoch, pollers=pollers) as media:
            started = time.monotonic_ns()
            with serve(OWNERS, "--ring", *args, **opts) as (proc, client):
                open_ns = time.monotonic_ns() - started
                stage = dict(initial=client.dbsize(), native_mtls=client.info()["native_mtls"])
                cmd = [sys.executable, "-B", LOADER, "verify" if epoch else "resume",
                       journal, HOST, "6502", root, "--workers", str(WORKERS), "--socket-timeout", "60"]
                if not epoch and mode == "MSETNX":
                    cmd.append("--msetnx")
                stage["client"] = json.loads(subprocess.check_output(cmd, env=env, timeout=600))
                with progress.journal(journal, readonly=True) as db:
                    done = progress.read(db)
                check(done == replace(state, done=state.count), "changed or incomplete journal")
                stage["snapshot"] = snapshot(client, counts, 0, geometry)
                if combine is not None:
                    mset_counters(stage, client)
                    check(stage["combine"] == (combine and not epoch), "incorrect write policy")
                    stage["open_ns"] = open_ns
                kill(proc)
            counters = media()
            stage["controller_bytes"] = counters["bytes_written"]
            if combine is not None:
                stage["controller_writes"] = counters["num_write_ops"]
                stage["target_cpus"] = sorted(g["cpu"] for g in counters["groups"])
        row[label] = stage
    return row


if __name__ == "__main__":
    state = progress.Progress(LIMIT - COUNT, COUNT, STEP, secrets.token_bytes(32))
    scan = parse(subprocess.check_output(["./route_counts", str(state.first), str(COUNT), "4"]))
    counts = plan(scan["bins"], OWNERS)["counts"]
    rows = []
    with Path(sys.argv[1]).open("x") as out:
        for mode in ORDER:
            with tempfile.TemporaryDirectory(dir="/tmp") as name:
                rows.append(run(Path(name), mode, state, counts))
                print(json.dumps(rows[-1]), file=out, flush=True)
    report(rows)
