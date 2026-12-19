# SPDX-License-Identifier: BUSL-1.1
"""Exercise towerctl health against isolated SPDK file namespaces without a database."""
import os
from pathlib import Path
import subprocess
import tempfile
import uuid

from durable_report import check
from resume_capacity import four_controllers, target
from spdk_group import TRANSPORT
from nvme_wear import compare, snapshot


def probe(root, mode, transport, identity):
    proc = subprocess.run(["taskset", "-c", "2", "./towerctl", mode, transport, identity],
                          capture_output=True, timeout=30)
    if identity == "WRONG":
        check(proc.returncode and b"serial mismatch" in proc.stderr and not proc.stdout,
              "wrong serial accepted or partial health output")
        return
    proc.check_returncode()
    output = root / mode
    output.write_bytes(proc.stdout)
    return snapshot(output)


with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 4096*4096)
    with target(root, images, 0) as counters:
        start = counters()
        layout = four_controllers(root)
        group = probe(root, "health-set", layout, "4")
        layout.write_text(layout.read_text().replace("tcp ", "tcp-rotate512 ", 1))
        check(probe(root, "health-set", layout, "4") == group, "rotated health identity")
        single = probe(root, "health-tcp", TRANSPORT, "TOWER0001")
        probe(root, "health-tcp", TRANSPORT, "WRONG")
        check(counters() == start, "health probe changed namespace I/O counters")
        check(len(group[1]) == 4 and group[1][:1] == single[1], "snapshot identity")
        # This version of nvmf_tgt supplies zero placeholders for AIO bdevs.
        check(all(not any(smart) and not gid for _, gid, smart, _ in group[1]),
              "unexpected emulated SMART page")
        try:
            compare(group, group)
        except ValueError as exc:
            check("empty SMART log" in str(exc), "unexpected comparison failure")
        else:
            raise ValueError("emulated target accepted as physical evidence")
        print("verified four identities, no namespace I/O, rejected wrong serial and empty SMART")
