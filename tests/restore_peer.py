# SPDX-License-Identifier: BUSL-1.1
"""Pass a synthetic cold backup between two kernels. Never use live files."""
from contextlib import closing
from hashlib import sha256, shake_256
import json
import os
from pathlib import Path
import platform
import signal
import struct
import subprocess
import sys
import tempfile
import time

from network import Client, serve

snapshot = Path(__file__).resolve().parents[1] / "tools/snapshot.py"
count = 512


def boot():
    if platform.system() == "Linux":
        identity = Path("/proc/sys/kernel/random/boot_id").read_bytes()
    elif platform.system() == "Darwin":
        identity = subprocess.check_output(["sysctl", "-n", "kern.bootsessionuuid"])
    else:
        raise RuntimeError("expected Linux or macOS")
    return sha256(identity.strip()).hexdigest()


def key(i):
    return shake_256(f"key-{i}".encode()).digest(256)


def value(i, version):
    return shake_256(f"data-{i}-{version}".encode()).digest(8192)


def transfer(mode, src, dest):
    subprocess.run([sys.executable, "-B", snapshot, mode, src, dest, "--towerctl", sys.argv[2],
                    "--shards", "2", "--keys", "1024"], check=True, timeout=90)


def fingerprint(bundle):
    h = sha256((bundle / "data/manifest.json").read_bytes())
    h.update((bundle / "receipt.json").read_bytes())
    return h.hexdigest()


def check_wrapped(bundle):
    # The backup has already passed towerctl replay. Check that the selected
    # generation actually includes records on both sides of each ring.
    rows = json.loads((bundle / "data/manifest.json").read_bytes())["files"]
    assert len(rows) == 2
    for i, row in enumerate(rows):
        assert row["commit"].startswith("format=TOWERR02 ")
        generation = int(row["commit"].split()[1].split("=")[1])
        with (bundle / f"data/db.2.{i}").open("rb") as file:
            file.seek((generation % 2) * 4096)
            magic, epoch, head, used, blocks, _, _, _, gap = struct.unpack("<8s8Q", file.read(72))
        assert magic == b"TOWERR02" and epoch == generation and blocks == 2048
        assert head < blocks - 2 - gap and head + used > blocks - 2


def create(bundle, ring, ring_cache=False):
    with tempfile.TemporaryDirectory() as name:
        db = Path(name) / "db"
        options = dict(shards=2, reactor=True, ring=ring, pages=2048 if ring else 4096)
        if ring_cache:
            options.update(cache_mib=6, ring_cache=True)
        with serve(str(db), **options) as (port, proc), closing(Client(port)) as c:
            for version in range(3):
                for i in range(count):
                    assert c("SET", key(i), value(i, version)) == b"+OK"
            for i in range(0, count, 11):
                assert c("DEL", key(i)) == b":1"
            info = c("INFO").splitlines()
            switches = int(next(s.split(b":")[1] for s in info if s.startswith(b"checkpoints:")))
            assert switches >= 2 and b"rejected_commands:0" in info
            if ring_cache:
                assert b"ring_cache:1" in info and b"cache_mib:12" in info
                hits = int(next(s.split(b":")[1] for s in info if s.startswith(b"cache_page_hits:")))
                assert hits > 0
            assert c("PEXPIRE", key(2), 86400000) == b":1"
            assert c("PEXPIRE", key(1), 1000) == b":1"
            assert int(c("PTTL", key(1))[1:]) > 0
            proc.kill()
            assert proc.wait(10) == -signal.SIGKILL
        transfer("backup", db, bundle)
    assert not db.parent.exists()
    if ring:
        check_wrapped(bundle)
    receipt = dict(boot=boot(), switches=switches, ring=ring)
    if ring_cache:
        receipt.update(ring_cache_mib=12, cache_hits=hits)
    (bundle / "receipt.json").write_text(json.dumps(receipt, sort_keys=True))
    digest = fingerprint(bundle)
    work = "circular reclamation commits" if ring else "bank switches"
    print(f"source removed, {switches} {work}, backup digest {digest}")
    if "GITHUB_OUTPUT" in os.environ:
        with open(os.environ["GITHUB_OUTPUT"], "a") as out:
            print(("ring_digest=" if ring else "digest=") + digest, file=out)


def restore(bundle, ring):
    expected = os.environ["TOWER_BACKUP_SHA256"]
    if fingerprint(bundle) != expected:
        raise ValueError("unexpected snapshot receipt or manifest")
    receipt = json.loads((bundle / "receipt.json").read_text())
    if receipt.get("ring", False) != ring:
        raise ValueError("unexpected storage layout")
    if receipt["boot"] == boot():
        raise ValueError("restore requires a different running kernel")
    time.sleep(1.05)  # The short absolute deadline must have elapsed.
    with tempfile.TemporaryDirectory() as name:
        target = Path(name) / "recovery"
        transfer("restore", bundle, target)
        db = target / "data/db"
        if ring:
            check_wrapped(bundle)
        for attempt in range(2):
            # The bank format also permits a first pass with file workers.
            options = dict(shards=2, reactor=ring or bool(attempt), ring=ring,
                           pages=2048 if ring else 4096)
            with serve(str(db), **options) as (port, _), closing(Client(port)) as c:
                if "ring_cache_mib" in receipt:
                    assert ring and receipt["ring_cache_mib"] == 12 and receipt["cache_hits"] > 0
                    info = c("INFO").splitlines()
                    assert b"ring_cache:0" in info and b"cache_mib:0" in info
                for i in range(count):
                    wanted = None if not i % 11 or i == 1 else value(i, 2)
                    if i == 3 and attempt:
                        wanted = value(i, 3)
                    assert c("GET", key(i)) == wanted, i
                assert 0 < int(c("PTTL", key(2))[1:]) <= 86400000
                if not attempt:
                    assert c("SET", key(3), value(3, 3)) == b"+OK"
        assert fingerprint(bundle) == expected
        layout = "wrapped rings" if ring else "banks"
        print(f"{layout} verified different kernels, both recovered shards, 1024 key checks, "
              "47 deletes, expired and live TTLs, post-restore durable mutation")


if __name__ == "__main__":
    flags = sys.argv[5:]
    if (not __debug__ or len(sys.argv) < 5 or sys.argv[3] not in ("create", "restore") or
            flags not in ([], ["--ring"], ["--ring", "--ring-cache"]) or
            (sys.argv[3] == "restore" and "--ring-cache" in flags)):
        raise SystemExit("use python3 restore_peer.py TOWERD TOWERCTL create|restore BUNDLE "
                         "[--ring [--ring-cache on create only]]")
    if sys.argv[3] == "create":
        create(Path(sys.argv[4]), bool(flags), "--ring-cache" in flags)
    else:
        restore(Path(sys.argv[4]), bool(flags))
