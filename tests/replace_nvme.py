# SPDX-License-Identifier: BUSL-1.1
"""Use only with the two disposable RAM-backed subsystems created by ci/stall.sh."""
from hashlib import shake_256
import json
from pathlib import Path
import signal
import struct
import subprocess
import sys
import tempfile
import time

from spdk_group import serve, shard, TRANSPORT

n, layout = int(sys.argv[1]), sys.argv[2]
assert n in (1, 2, 4) and layout in ("ring", "banks")
replacement = TRANSPORT + ".replacement"
opts = ["--ring"] if layout == "ring" else []
pages = 2304 if opts else 4096
width = 288 if opts else 256
groups = [[] for _ in range(n)]
i = 0
while min(map(len, groups)) < width:
    key = shake_256(f"key-{i}".encode()).digest(256)
    bucket = groups[shard(key, n)]
    if len(bucket) < width:
        bucket.append(key)
    i += 1


def value(key, version):
    return shake_256(key + bytes([version])).digest(8192)


def stats(device):
    data = json.loads(subprocess.check_output(
        ["rpc.py", "bdev_get_iostat", "-b", device], timeout=10))["bdevs"]
    row, = data
    assert row["name"] == device
    return tuple(row[k] for k in ("bytes_read", "bytes_written", "bytes_unmapped"))


def snapshot(action, src, dest, *options, error=None):
    cmd = [sys.executable, "-B", "/src/tools/snapshot.py", action, src, dest, "--towerctl",
           "./towerctl", "--keys", "1024", "--shards", str(n), *options]
    proc = subprocess.run(cmd, capture_output=True, timeout=90, text=True)
    if error is None:
        assert not proc.returncode and f"verified {n} shards" in proc.stdout, (proc.stdout, proc.stderr)
    else:
        assert proc.returncode and error in proc.stderr, (error, proc.stdout, proc.stderr)


def check(peer, updated):
    assert peer.dbsize() == n * (width - 1)
    for group in groups:
        for i in range(0, width, 16):
            part = group[i:i+16]
            assert peer.mget(part) == [
                None if k == group[0] else value(k, 4 if updated and k == group[2] else 3)
                for k in part]
        assert abs(time.time_ns()//10**6 + peer.pttl(group[1]) - deadlines[group[1]]) < 1500


def shape(bundle):
    entries = json.loads((bundle/"data/manifest.json").read_bytes())["files"]
    gaps = []
    for owner, row in enumerate(entries):
        epoch = int(row["commit"].split()[1].split("=")[1])
        with (bundle/f"data/db.{n}.{owner}").open("rb") as f:
            f.seek((epoch % 2)*4096)
            fmt, version, head, used, size, _, _, _, gap = struct.unpack("<8s8Q", f.read(72))
        assert version == epoch and size == pages and row["bytes"] == pages * 4096
        if opts:
            assert fmt == b"TOWERR02" and head + used > pages - 2 and gap == 1, (head, used, gap)
        else:
            assert fmt == b"TOWER001" and head == 1 and gap == 0, (head, used)
        gaps.append(gap)
    return sum(gaps)


with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    deadlines = {}
    saved, second = root/"image", root/"repeat"
    # Cross runtimes in both directions on the single-owner cases.
    with serve(n, "--initialize", *opts, limit=1024, seastar=n == 1 and bool(opts)) as (p, peer):
        for version in (1, 2, 3):
            for keys in zip(*groups):
                for key in keys:
                    assert peer.set(key, value(key, version))
        for group in groups:
            assert peer.delete(group[0]) == 1
            assert peer.pexpire(group[1], 300000)
            deadlines[group[1]] = time.time_ns()//10**6 + peer.pttl(group[1])
        meta = peer.info()
        assert meta["checkpoints"] >= n and not meta["storage_refusals"]
        p.kill()
        assert p.wait(12) == -signal.SIGKILL

    origin = stats("scratch")
    snapshot("backup-tcp", TRANSPORT, saved)
    gaps = shape(saved)
    manifest = saved/"data/manifest.json"
    initial = manifest.read_bytes()
    # Make the original unavailable over NVMe/TCP.
    subprocess.run(["rpc.py", "nvmf_delete_subsystem", TRANSPORT.split("subnqn:")[1]],
                   timeout=15, check=True)
    before = stats("replacement")

    def install(serial="TOWER0002", error=None):
        snapshot("restore-tcp", saved, replacement, "--expect-serial", serial, error=error)

    install("TOWER0001", "serial mismatch")
    manifest.write_bytes(initial + b"\n")
    install(error="manifest mismatch")
    # Change a replay claim while retaining canonical JSON and the file hashes.
    fake = json.loads(initial)
    row = fake["files"][-1]
    row["commit"] = row["commit"].split(" indexed=")[0] + " indexed=0"
    manifest.write_text(json.dumps(fake, indent=2, sort_keys=True) + "\n")
    install(error="commit mismatch")
    manifest.write_bytes(initial)
    last = saved / f"data/db.{n}.{n-1}"
    with last.open("r+b") as f:
        f.seek(-1, 2)
        old = f.read(1)
        f.seek(-1, 2)
        f.write(bytes([old[0] ^ 1]))
    install(error="manifest mismatch")
    with last.open("r+b") as f:
        f.seek(-1, 2)
        f.write(old)
    assert stats("replacement")[1:] == before[1:]
    install()
    restored = stats("replacement")
    assert restored[0]-before[0] >= n*pages*4096 and restored[1] > before[1] and restored[2] == before[2]
    install(error="not entirely zero")
    snapshot("backup-tcp", replacement, second)
    assert stats("replacement")[1:] == restored[1:]
    assert (second/"data/manifest.json").read_bytes() == initial == manifest.read_bytes()
    assert stats("scratch")[1:] == origin[1:]

    with serve(n, *opts, limit=1024, transport=replacement, seastar=n == 1 and not opts) as (p, peer):
        check(peer, False)
        for group in groups:
            assert peer.set(group[2], value(group[2], 4))
        p.kill()
        assert p.wait(12) == -signal.SIGKILL
    with serve(n, *opts, limit=1024, transport=replacement) as (_, peer):
        check(peer, True)
    print(f"REPLACEMENT layout={layout} owners={n} pages={pages} keys={n*width} "
          f"writes={3*n*width} deletes={n} ttls={n} gap_pages={gaps} source_writes=0 "
          f"rejected=5 rejected_writes=0 installed_bytes={restored[1]-before[1]} "
          f"manifest_match=1 post_restore_writes={n} verified={2*n*width}", flush=True)
