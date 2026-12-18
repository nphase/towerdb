# SPDX-License-Identifier: BUSL-1.1
"""Test scratch regions on a disposable file-backed SPDK target. No PCI access."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from resume_capacity import kill, target
from spdk_group import TRANSPORT, command, env, serve

REGION = 512 << 20


def reject(slot, serial, reason):
    cmd = command(4, "--initialize", "--ring", scratch=dict(pci=None))
    result = subprocess.run(cmd, env=dict(env, TOWER_SCRATCH_SERIAL=serial, TOWER_SCRATCH_SLOT=str(slot)),
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
    assert result.returncode == 1 and reason in result.stderr, result.stderr


with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    first = next(iter(images))
    for image in images:
        with image.open("xb") as f:
            f.truncate(4*REGION if image == first else 4096*64)
    with first.open("r+b") as f:
        # Keep a guard before slot 1 and a nonzero page at the very
        # end of slot 3. Descriptor-only preflight cannot see the latter.
        for offset in (REGION-4096, 4*REGION-4096):
            f.seek(offset)
            f.write(b"sentinel")
        f.flush()
        os.fsync(f.fileno())
    with target(root, images, 0) as counters:
        reject(1, "wrong", b"invalid scratch serial")
        reject(0, "TOWER0001", b"invalid scratch serial")
        reject(4, "TOWER0001", b"outside namespace")
        reject(3, "TOWER0001", b"not entirely zero")
        assert counters()["bytes_written"] == [0]*4
        for slot in (1, 2):
            settings = dict(slot=slot, serial="TOWER0001", pci=None)
            with serve(4, "--initialize", "--ring", scratch=settings, startup=60) as (proc, db):
                assert db.info()["scratch_device_pages"] == 4*REGION//4096
                assert db.get("same") is None
                assert db.set("same", bytes([slot])*8192)
                kill(proc)
        assert not any(counters()["bytes_written"][1:])
    with target(root, images, 1) as counters:
        for slot in (2, 1):
            settings = dict(slot=slot, serial="TOWER0001", pci=None)
            with serve(4, "--ring", scratch=settings) as (_, db):
                assert db.get("same") == bytes([slot])*8192
        # Exercise the real snapshot exporter against the first region
        # after a second region has been written and both have reopened.
        previous = counters()["bytes_written"]
        output = root/"export"
        subprocess.run([sys.executable, "-B", Path(__file__).resolve().parents[1]/"tools/snapshot.py",
                        "backup-tcp", TRANSPORT, output, "--towerctl", "./towerctl_scratch",
                        "--shards", "4", "--keys", "2048"], check=True, timeout=90,
                       env=dict(env, TOWER_SCRATCH_SERIAL="TOWER0001", TOWER_SCRATCH_SLOT="1"))
        assert previous == counters()["bytes_written"]
        assert all((output/f"data/db.4.{i}").stat().st_size == REGION//4 for i in range(4))
    with first.open("rb") as f:
        for offset in (REGION-4096, 4*REGION-4096):
            f.seek(offset)
            assert f.read(8) == b"sentinel"
print("verified serial, bounds, nonblank rejection, both regions, offline export and guard pages")
