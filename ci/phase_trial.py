# SPDX-License-Identifier: BUSL-1.1
"""Run the offset and rate controls on temporary loopback SPDK AIO files only."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import uuid

from durable_report import check
from resume_capacity import target, TRANSPORT


def exercise(root, output):
    images = {root / f"image{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(170 << 30)

    def invoke(slot, write=False, serial="TOWER0001", binary="./phase_probe", error=None):
        args = [binary, "tcp", TRANSPORT, "write-new" if write else "verify"]
        if write:
            args.append(output / (slot + ".bin"))
        env = dict(os.environ, TOWER_SCRATCH_SERIAL=serial, TOWER_SCRATCH_SLOT=slot)
        p = subprocess.run(args, env=env, capture_output=True, timeout=90, text=True)
        if error:
            check(p.returncode == 1 and error in p.stderr, "unexpected guard result")
            return
        line = f"verified {int(slot[-2:])} 4096 131072"
        check(p.returncode == 0 and p.stdout.splitlines().count(line) == 1,
              f"{slot} failed {p.stderr[-300:]}")
        with (output / (slot + (".done" if write else ".verified"))).open("x") as f:
            f.write(line+"\n")

    with target(root, images, 1) as counters:
        invoke("phase-01", True, serial="wrong", error="invalid phase serial")
        invoke("probe-01", True, error="invalid phase serial")
        invoke("phase-17", True, error="invalid phase region")
        invoke("phase-01", True, binary="./address_probe", error="invalid probe serial")
        check(counters()["bytes_written"] == [0]*4, "guard wrote to fixture")
        for i in range(1, 17):
            slot = f"phase-{i:02}"
            invoke(slot, True)
            invoke(slot)
            invoke(slot, True, error="nonempty probe region")
            check(counters()["bytes_written"] == [i*4*4096*2*4096, 0, 0, 0], "target byte count")
            print(slot, "verified all 131072 pages twice", flush=True)


if __name__ == "__main__":
    output = Path(sys.argv[1])
    output.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory() as work:
        exercise(Path(work), output)
