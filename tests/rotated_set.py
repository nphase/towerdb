# SPDX-License-Identifier: BUSL-1.1
"""Private AIO-backed SPDK sets only. Never accept device paths or transports."""
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from resume_capacity import target, kill
from spdk_group import TRANSPORT, command, env, serve, shard


def layout(root, name, members, rotating):
    path = root / name
    mode = "tcp-rotate512" if rotating else "tcp"
    path.write_text(f"{mode} {uuid.uuid4().hex} 4 2\n" + "".join(
        f"TOWER{i:04}\t{TRANSPORT}" + (f".{i}" if i != 1 else "") + "\n" for i in members))
    return path


def reject(cmd, reason):
    result = subprocess.run(cmd, env=env, capture_output=True, timeout=30, text=True)
    assert result.returncode and reason in result.stderr, (reason, result.stderr)


def snapshot(action, source, dest, serials=None, error=None):
    cmd = [sys.executable, "-B", "/src/tools/snapshot.py", action, source, dest, "--towerctl",
           "./towerctl", "--keys", "2048", "--shards", "4"]
    if serials:
        cmd.extend(["--expect-serial", serials])
    if error:
        reject(cmd, error)
    else:
        subprocess.run(cmd, check=True, timeout=60)


def verify(path):
    out = subprocess.check_output(["./towerctl", "verify-set", path, "4", "2048"], timeout=30)
    assert out.count(b"format=TOWERR02 ") == 4
    return out


def images(root, label, sizes):
    drives = {}
    for i, pages in enumerate(sizes):
        image = root / f"{label}{i}"
        with image.open("xb") as disk:
            disk.truncate(2 * pages * 4096)
        drives[image] = uuid.uuid4()
    return drives


keys = [[] for _ in range(4)]
for i in range(500):
    key = bytes([i % 256]) * 254 + i.to_bytes(2, "little")
    bucket = keys[shard(key, 4)]
    if len(bucket) < 16:
        bucket.append(key)
assert all(len(group) == 16 for group in keys)
ledger = {}


def write(client, start, end):
    for seq in range(start, end):
        for owner in range(4):
            k = keys[owner][seq % 16]
            v = bytes((owner,)) + seq.to_bytes(4, "little") + b"v" * 8187
            assert client.set(k, v)
            ledger[k] = v


def check(client, rotated, generation):
    info = client.info()
    assert info.get("nvme_rotated_pages_per_owner") == (512 if rotated else None)
    assert info["nvme_set_pages"] == 4 * (4096 + 512 * rotated)
    assert info["nvme_namespace_pages"] == info["nvme_set_pages"] // 2
    assert info["nvme_shard_pages"] == 4096 and info["commit_generations"] == 4 * generation
    for k, v in ledger.items():
        assert client.get(k) == v


with tempfile.TemporaryDirectory() as work:
    root = Path(work)
    plain = layout(root, "plain", [1, 2], False)
    ring = layout(root, "rotated", [3, 4], True)
    legacy = root / "legacy"
    legacy.write_text(ring.read_text().replace("-rotate512", ""))
    other = layout(root, "foreign", [3, 4], True)
    # Keep the generation oracle independent of maintenance. The final
    # fresh set exercises the default cleaner separately.
    base = ["--ring", "--async-reclaim", "--async-probes"]
    flags = [*base, "--ring-start-pct", "90"]
    drives = images(root, "first", (4096, 4096, 4608, 4608))
    serials = "TOWER0003,TOWER0004"
    with target(root, drives, 1) as counters:
        with serve(4, "--initialize", *flags, nvme_set=plain) as (proc, client):
            write(client, 0, 530)
            check(client, False, 531)
            kill(proc)
        source = verify(plain)
        snapshot("backup-set", plain, root / "before")
        snapshot("restore-set", root / "before", ring, serials)
        stable = counters()["bytes_written"]
        assert verify(ring) == source
        snapshot("backup-set", ring, root / "converted")
        assert (root / "before/data/manifest.json").read_bytes() == (
            root / "converted/data/manifest.json").read_bytes()
        reject(command(4, *flags, nvme_set=legacy), "no valid commit")
        reject(command(4, *flags, "--initialize", nvme_set=legacy), "blank commit pages")
        reject(command(4, *flags, "--initialize", nvme_set=ring), "blank commit pages")
        reject(command(4, *flags, nvme_set=other), "identity mismatch")
        reject(command(4, nvme_set=ring), "requires --ring")
        snapshot("restore-set", root / "before", ring, serials, "not entirely zero")
        assert counters()["bytes_written"] == stable
        with serve(4, *flags, nvme_set=ring) as (proc, client):
            check(client, True, 531)
            write(client, 530, 1060)
            check(client, True, 1061)
            kill(proc)
    # Verify both guards and exactly the last 512 entries per physical slice
    # after losing the target process as well as the database.
    for member, image in enumerate(list(drives)[2:]):
        with image.open("rb") as disk:
            for local in range(2):
                offset = 4608 * local
                disk.seek(offset * 4096)
                for i in range(2):
                    raw = disk.read(4096)
                    assert raw[:8] == b"TWRGRD01" and int.from_bytes(raw[8:16], "little") == 531
                    assert int.from_bytes(raw[24:32], "little") == i
                disk.seek((offset + 4096) * 4096)
                for slot in range(512):
                    raw = disk.read(4096)
                    assert raw[:8] == b"TWRROT01"
                    assert int.from_bytes(raw[8:16], "little") == 1061 - ((1061 - slot) % 512)
                    assert int.from_bytes(raw[56:64], "little") == member * 2 + local
                    assert int.from_bytes(raw[4056:4064], "little") == 531
    with target(root, drives, 2):
        with serve(4, *flags, nvme_set=ring) as (proc, client):
            check(client, True, 1061)
            write(client, 1060, 1061)
            kill(proc)
        snapshot("backup-set", ring, root / "current")
        current = verify(ring)
        assert verify(plain) == source
    # Roll back into a *new* ordinary set, preserving post-conversion writes.
    fresh = images(root, "second", (4096, 4096, 4608, 4608))
    rollback = layout(root, "rollback", [1, 2], False)
    clean = layout(root, "clean", [3, 4], True)
    with target(root, fresh, 3):
        snapshot("restore-set", root / "current", rollback, "TOWER0001,TOWER0002")
        assert verify(rollback) == current
        with serve(4, *flags, nvme_set=rollback) as (_, client):
            check(client, False, 1062)
        with serve(4, "--initialize", *base, nvme_set=clean) as (proc, client):
            write(client, 1061, 1077)
            check(client, True, 17)
            write(client, 1077, 2500)
            info = client.info()
            assert info["checkpoints"] and all(info[f"reactor_{i}_ring_wraps"] for i in range(4))
            kill(proc)
        with serve(4, *base, nvme_set=clean) as (_, client):
            assert client.info()["commit_generations"] >= info["commit_generations"]
            for k, v in ledger.items():
                assert client.get(k) == v
    print("verified conversion, wrap, rollback and fresh initialization with four process kills")
