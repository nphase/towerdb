# SPDX-License-Identifier: BUSL-1.1
"""Reject an oversized population before any SET and verify an exact-fit four-owner load."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

from durable_report import check
from resume_capacity import HOST, LOADER, OWNERS, certificates, env, four_controllers, kill, serve, target
from route_capacity import LIMIT, parse, plan


def run(root):
    count = 16384
    first = LIMIT - count
    routes = root/"routes.json"
    routes.write_bytes(subprocess.check_output(["./route_counts", str(first), str(count), "4"]))
    size = plan(parse(routes.read_bytes())["bins"], OWNERS)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(OWNERS)}
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, size["pages"] * 4096)
    certificates(root)
    opts = dict(limit=size["peak"], nvme_set=four_controllers(root), mtls=(HOST, root))
    witness = root/"load.db"

    def cmd(action, histogram, *extra):
        return [sys.executable, "-B", LOADER, action, witness, HOST, "6502", root,
                "--routes", histogram, "--workers", "4", *extra]

    with target(root, images, 0) as counters:
        with serve(OWNERS, "--initialize", "--ring", **opts) as (proc, client):
            base = counters()
            full = Path(__file__).resolve().parents[1]/"docs/results/routes-100b.json"
            bad = cmd("load", full, "--count", str(LIMIT), "--checkpoint-keys", "1024")
            refusal = subprocess.run(bad, env=env, capture_output=True, timeout=30)
            check(refusal.returncode and b"owner 0 needs 25000083032 keys" in refusal.stderr
                  and not witness.exists() and client.dbsize() == 0 and counters() == base,
                  "undersized server changed")
            good = cmd("load", routes, "--first", str(first), "--count", str(count),
                       "--checkpoint-keys", "1024", "--msetnx")
            loaded = json.loads(subprocess.check_output(good, env=env, timeout=180))
            check(loaded["written"] == count and loaded["routing"]["observed_keys"] == size["counts"]
                  and client.info()["checkpoints"] == 0, "load crossed cleaning trigger")
            kill(proc)
    with target(root, images, 1) as counters:
        with serve(OWNERS, "--ring", **opts) as (_, client):
            verified = json.loads(subprocess.check_output(cmd("verify", routes), env=env, timeout=180))
            check(verified["action"] == "verify" and verified["count"] == count
                  and verified["routing"] == loaded["routing"] and client.dbsize() == count
                  and counters()["bytes_written"] == [0]*OWNERS, "changed distribution or recovery writes")
    return verified


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as d:
        print(json.dumps(run(Path(d)), sort_keys=True))
