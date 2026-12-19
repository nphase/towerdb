# SPDX-License-Identifier: BUSL-1.1
"""Force-stop the rotating and two-page controls on a disposable SPDK AIO target."""
from pathlib import Path
import sys
import tempfile
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from resume_capacity import target, kill
from spdk_group import serve, shard


def trial(root, slot, pages):
    scratch = dict(serial="TOWER0001", region=f"rotate-{slot}", slot=53+slot, pci=None)
    keys = [[] for _ in range(4)]
    for i in range(500):
        k = bytes([i % 256]) * 254 + i.to_bytes(2, "little")
        bucket = keys[shard(k, 4)]
        if len(bucket) < 16:
            bucket.append(k)
    assert all(len(group) == 16 for group in keys)
    ledger = {}
    with serve(4, "--ring", "--initialize", scratch=scratch) as (p, client):
        assert client.info()["scratch_descriptor_pages"] == pages
        for seq in range(530):
            for owner in range(4):
                k = keys[owner][seq % 16]
                v = bytes((owner,)) + seq.to_bytes(2, "little") + b"v" * 8189
                assert client.set(k, v)
                ledger[k] = v
        assert client.info()["commit_generations"] == 4 * 531
        kill(p)
    # Check generations on the backing file before the first database reopen.
    with (root / "image0").open("rb") as f:
        f.seek((196 + 4*(slot-1) + 1) << 29)
        for owner in range(4):
            for i in range(512):
                raw = f.read(4096)
                if i >= pages:
                    assert raw == bytes(4096)
                    continue
                assert raw[:8] == b"TWRLAB01"
                assert int.from_bytes(raw[8:16], "little") == 531 - ((531-i) % pages)
                assert int.from_bytes(raw[56:64], "little") == owner
                assert int.from_bytes(raw[80:88], "little") == pages
    for attempt in range(2):
        with serve(4, "--ring", scratch=scratch) as (p, client):
            assert client.info()["commit_generations"] == 4 * (531 + attempt)
            for k, v in ledger.items():
                assert client.get(k) == v
            if not attempt:
                for group in keys:
                    k = group[0]
                    assert client.set(k, b"after")
                    ledger[k] = b"after"
                kill(p)
    print(f"verified {pages} pages per owner, 2124 durable SETs, 2 process kills, 128 GETs")


with tempfile.TemporaryDirectory() as d:
    directory = Path(d)
    images = {directory / f"image{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(128 << 30)
    with target(directory, images, 1):
        trial(directory, 1, 2)
        trial(directory, 2, 512)
