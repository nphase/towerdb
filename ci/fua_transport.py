# SPDX-License-Identifier: BUSL-1.1
"""A stock build must refuse FUA on every TCP path before initialization."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

from durable_report import check
from resume_capacity import four_controllers, target
from spdk_group import command, env


def reject(owners, flag, reason, **kwargs):
    cmd = command(owners, "--ring", "--initialize", *flag, **kwargs)
    p = subprocess.run(cmd, capture_output=True, env=env, timeout=20)
    check(p.returncode != 0 and reason in p.stderr, f"expected {reason!r} in {p.stderr[-250:]!r}")


def run(root):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 1024*4096)
    with target(root, images, "transport") as counters:
        layout = four_controllers(root)
        for seastar in (False, True):
            reject(1, ["--descriptor-fua"], b"descriptor FUA requires direct PCIe", seastar=seastar)
            reject(1, ["--test-descriptor-fua", "1"], b"unknown option", seastar=seastar)
        reject(4, ["--descriptor-fua"], b"descriptor FUA requires direct PCIe", nvme_set=layout)
        reject(4, ["--descriptor-fua"], b"descriptor FUA requires direct PCIe")
        writes = counters()["bytes_written"]
        check(writes == [0]*4, "unsupported FUA modified the test namespaces")
    return dict(refusals=6, bytes_written=writes)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        result = run(Path(tmp))
    with Path(sys.argv[1]).open("x") as out:
        print(json.dumps(result), file=out)
