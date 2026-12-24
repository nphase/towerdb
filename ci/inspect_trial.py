# SPDX-License-Identifier: BUSL-1.1
"""Replay committed data directly from disposable file-backed SPDK namespaces."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import uuid

from resume_capacity import HOST, TRANSPORT, certificates, four_controllers, kill, serve, target
from durable_report import check
from reactor_group import shard


def run(root, width, ring):
    certificates(root)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 2048*4096)
    layout = four_controllers(root) if width > 1 else None
    options = dict(limit=128, nvme_set=layout, mtls=(HOST, root))
    marker = os.urandom(8192)
    indexed = [0] * width
    with target(root, images, 0):
        with serve(width, "--initialize", *(["--ring"] if ring else []), **options) as (proc, client):
            for i in range(96):
                key = i.to_bytes(8, "little")
                owner = shard(key, width)
                value = marker if owner == width-1 and not indexed[owner] else key*1024
                check(client.set(key, value), "populate fixture")
                indexed[owner] += 1
            epoch = client.info()["commit_generations"]
            kill(proc)

    def verify(limit, failure=None, compact=False, dense=False):
        mode = ["--dense-index"] if dense else ["--compact-index"] if compact else []
        cmd = ["taskset", "-c", "2", "./towerctl", *mode, "verify-set" if layout else "verify-tcp",
               layout or TRANSPORT, str(width), str(limit)]
        p = subprocess.run(cmd, capture_output=True, timeout=30)
        if failure:
            check(p.returncode and failure in p.stderr and not p.stdout, "negative verification")
            return
        p.check_returncode()
        pattern = rb"owner=(\d+) format=(TOWERR02|TOWER001) generation=(\d+) pages=(\d+) indexed=(\d+)"
        lines = [re.fullmatch(pattern, line) for line in p.stdout.splitlines()]
        check(len(lines) == width and all(lines), "incomplete verification output")
        check(sum(int(m[3]) for m in lines) == epoch and
              all(int(m[1]) == i and m[2] == (b"TOWERR02" if ring else b"TOWER001")
                  and int(m[4]) > 0 and int(m[5]) == indexed[i] for i, m in enumerate(lines)),
              "wrong epoch, format or record count")
        return p.stdout

    with target(root, images, 1) as counters:
        summary = verify(128)
        if ring:
            check(verify(128, compact=True) == summary, "index width changed the recovered commit")
            verify(2, b"capacity", compact=True)
            check(verify(128, dense=True) == summary, "dense index changed the recovered commit")
            verify(2, b"capacity", dense=True)
        else:
            verify(128, b"compact index requires circular log", compact=True)
            verify(128, b"dense index requires circular log", dense=True)
        verify(2, b"capacity")
        check(not any(counters()["bytes_written"]), "verification wrote to a namespace")
    # Change one byte of an actual value in the last disposable member while
    # the target is down. Earlier owners must produce no partial success log.
    final = list(images)[width-1]
    raw = final.read_bytes()
    check(raw.count(marker) == 1, "expected one full-size canary")
    with final.open("r+b") as f:
        f.seek(raw.index(marker)+64)
        f.write(bytes([marker[64] ^ 1]))
    with target(root, images, 2) as counters:
        verify(128, b"CRC32C")
        if ring:
            verify(128, b"CRC32C", compact=True)
            verify(128, b"CRC32C", dense=True)
        check(not any(counters()["bytes_written"]), "rejected scan changed the source")
    return dict(owners=width, ring=ring, indexed=indexed, generations=epoch)


if __name__ == "__main__":
    for width in (1, 4):
        for ring in (False, True):
            with tempfile.TemporaryDirectory() as name:
                print(json.dumps(run(Path(name), width, ring)), flush=True)
