# SPDX-License-Identifier: BUSL-1.1
"""Local smoke check of the probe on a fresh sparse AIO fixture, no PCI devices."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from resume_capacity import target, TRANSPORT
from write_order import analyze


def exercise(root):
    images = {root / f"image{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(100 << 30)
    first = next(iter(images))
    trace = root / "trace"

    def run(trial, write=False, fail=None, serial="TOWER0001"):
        cmd = ["./address_probe", "tcp", TRANSPORT]
        cmd += ["write-new", trace] if write else ["verify"]
        env = dict(os.environ, TOWER_SCRATCH_SERIAL=serial, TOWER_SCRATCH_SLOT=trial)
        result = subprocess.run(cmd, env=env, capture_output=True, timeout=60, text=True)
        if fail:
            assert result.returncode == 1 and fail in result.stderr, result
        else:
            assert result.returncode == 0, result
            assert f"verified {int(trial[-2:])} 1000 131072" in result.stdout, result

    with target(root, images, 1) as counters:
        run("probe-01", True, "invalid probe serial", "TOWER0002")
        run("write-1", True, "invalid probe serial")
        run("probe-17", True, "invalid probe region")
        # A nonzero byte at the very end must prevent all four writers.
        offset = 133 * (1 << 29) - 1
        with first.open("r+b", buffering=0) as f:
            f.seek(offset)
            f.write(b"x")
            run("probe-01", True, "nonempty probe region owner 3 page 32767")
            f.seek(offset)
            f.write(b"\0")
        assert counters()["bytes_written"] == [0] * 4
        for i, trial in enumerate(("probe-01", "probe-10", "probe-16"), 1):
            run(trial, True)
            run(trial)
            run(trial, True, "nonempty probe region")
            assert counters()["bytes_written"] == [i * 4 * 1000 * 2 * 4096, 0, 0, 0]
            summary = analyze(trace.read_bytes(), int(trial[-2:]), pairs=1000)
            assert all(stage["n"] == 4000 for stage in summary["stages"].values())
            trace.rename(root / f"{trial}.bin")
        with first.open("r+b", buffering=0) as f:
            f.seek(132 * (1 << 29))
            f.write(bytes(4096))
        run("probe-01", False, "readback mismatch owner 0 page 0")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory))
    print("verified SPDK address probe, byte counts, guards and readback corruption")
