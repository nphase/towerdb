# SPDX-License-Identifier: BUSL-1.1
"""Reopen a latency fixture and check that all reads leave the image intact."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile

from network import Client, serve


def run(mode, path, count=64, size=8192, samples=512, valid=True):
    result = subprocess.run([sys.argv[2], mode, str(path), str(count), str(size), str(samples)],
                            capture_output=True, timeout=20)
    if not valid:
        assert result.returncode == 1 and not result.stdout, result
        return
    assert result.returncode == 0, result
    label, *fields = result.stdout.decode().split()
    info = dict(pair.split("=") for pair in fields)
    assert label == "READ" and info["backend"] == mode
    assert int(info["samples"]) == samples and int(info["keys"]) == count
    assert int(info["value_bytes"]) == size and int(info["generation"]) > 0
    assert int(info["pages_read"]) == samples * (3 if size == 8192 else 1)
    assert int(info["over_budget"]) <= samples
    times = [int(info[k]) for k in ("p50_ns", "p99_ns", "p999_ns", "max_ns")]
    assert times == sorted(times) and times[-1] > 0


with tempfile.TemporaryDirectory() as root:
    mode = "direct" if "--direct" in sys.argv else "file"
    path = root + "/db"
    image = Path(path + ".1.0")
    run(mode, image, valid=False)
    assert not image.exists()
    with serve(path, direct=mode == "direct") as (port, _):
        c = Client(port)
        for i in range(64):
            value = i.to_bytes(8, "little") + b"x" * (8192 - 8)
            assert c("SET", f"bench:{i}", value) == b"+OK"
        c.close()
        run(mode, image, valid=False)  # locked by the live server
    original = hashlib.sha256(image.read_bytes()).digest()
    run(mode, image)
    run(mode, image, count=65, valid=False)
    run(mode, image, size=128, valid=False)
    run(mode, image, samples=0, valid=False)
    assert hashlib.sha256(image.read_bytes()).digest() == original
    with serve(path) as (port, _):
        c = Client(port)
        assert c("SET", "bench:63", b"x" * 8192) == b"+OK"
        c.close()
    run(mode, image, samples=1, valid=False)  # preflight checks even unsampled keys
    blank = Path(root) / "blank"
    blank.write_bytes(bytes(4096 * 32))
    run(mode, blank, valid=False)
    assert not any(blank.read_bytes())
