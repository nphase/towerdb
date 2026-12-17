# SPDX-License-Identifier: BUSL-1.1
"""Restore a separate copy with no access to the original database."""
from network import Client, serve
from reactor_group import info, shard as owner
from pathlib import Path
import fcntl
import json
import subprocess
import sys
import tempfile
import time

script = Path(__file__).resolve().parents[1] / "tools/snapshot.py"


def run(mode, source, out, *, keys=1024, error=None):
    p = subprocess.run([sys.executable, "-B", script, mode, source, out, "--towerctl", sys.argv[2],
                        "--shards", "2", "--keys", str(keys)], text=True, capture_output=True, timeout=30)
    if error is None:
        assert p.returncode == 0 and "verified 2 shards" in p.stdout, p.stderr
    else:
        assert p.returncode != 0 and error in p.stderr, (p.returncode, p.stderr)
        assert not (out / "data").exists()


def refuse_raw(saved, *extra, error):
    # All checks here must fail before attempting to open a controller.
    p = subprocess.run([sys.executable, "-B", script, "restore-tcp", saved, "invalid-transport",
                        "--towerctl", sys.argv[2], "--shards", "2", "--keys", "1024", *extra],
                       text=True, capture_output=True, timeout=30)
    assert p.returncode and error in p.stderr, (p.returncode, p.stderr)


with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    db, saved, restored = root / "store", root / "backup", root / "recovery"
    pairs = [(bytes([i]) * 256, bytes([255 - i, 0, 10, 13]) * 2048) for i in range(32)]
    with serve(str(db), shards=2) as (port, _):
        c = Client(port)
        for key, value in pairs:
            assert c("SET", key, value) == b"+OK"
        assert c("PEXPIRE", pairs[1][0], 300000) == b":1"
        assert c("DEL", pairs[0][0]) == b":1"
        c.close()
        run("backup", db, root / "busy", error="failed")
    last = root / "store.2.1"
    moved = last.rename(root / "hidden")
    run("backup", db, root / "partial", error="store.2.1")
    last.symlink_to(moved)
    run("backup", db, root / "symlink", error="store.2.1")
    last.unlink()
    moved.rename(last)
    run("backup", db, saved)
    manifest = saved / "data/manifest.json"
    initial = manifest.read_bytes()
    serial = ["--expect-serial", "test-only"]
    refuse_raw(saved, error="requires --expect-serial")
    refuse_raw(saved, "--expect-serial", " " * 20, error="requires --expect-serial")
    refuse_raw(saved, "--expect-serial", "x" * 21, error="requires --expect-serial")
    with (saved / "data/db.2.1").open("rb") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        refuse_raw(saved, *serial, error="restore-tcp failed")
    rows = json.loads(initial)["files"]
    assert len(rows) == 2 and all("indexed=0" not in row["commit"] for row in rows)
    # Remove the disposable originals. Only backup files remain at restore time.
    for i in range(2):
        (root / f"store.2.{i}").unlink()
    run("restore", saved, root / "wrong", keys=1025, error="manifest mismatch")
    manifest.write_bytes(initial + b"\n")
    run("restore", saved, root / "changed", error="manifest mismatch")
    refuse_raw(saved, *serial, error="manifest mismatch")
    manifest.write_bytes(initial)
    shard = saved / "data/db.2.1"
    with shard.open("r+b") as f:
        f.seek(-1, 2)
        f.write(b"!")
    run("restore", saved, root / "damaged", error="manifest mismatch")
    refuse_raw(saved, *serial, error="manifest mismatch")
    with shard.open("r+b") as f:
        f.seek(-1, 2)
        f.write(b"\0")
    existing = root / "existing"
    existing.mkdir()
    (existing / "guard").write_text("keep")
    run("restore", saved, existing, error="exists")
    assert (existing / "guard").read_text() == "keep"
    run("restore", saved, restored)
    with serve(str(restored / "data/db"), shards=2) as (port, _):
        c = Client(port)
        assert c("GET", pairs[0][0]) is None
        for key, value in pairs[1:]:
            assert c("GET", key) == value
        assert 0 < int(c("PTTL", pairs[1][0])[1:]) <= 300000
        c.close()
    assert manifest.read_bytes() == initial


# Both owners wrap multiple times before a cold restore. Distinguish stale
# versions and verify the layout is preserved through an offline copy.
with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    db, saved, restored = root / "ring", root / "backup", root / "recovery"
    options = dict(shards=2, reactor=True, ring=True, pages=128)
    keys = [bytes([i]) * 256 for i in range(24)]
    with serve(str(db), **options) as (port, p):
        c = Client(port)
        for version in range(9):
            for key in keys:
                assert c("SET", key, key + bytes([version]) * 7936) == b"+OK"
        assert c("DEL", keys[0]) == b":1"
        assert c("PEXPIRE", keys[1], 300000) == b":1"
        c.close()
        p.kill()
        p.wait(10)
    run("backup", db, saved)
    rows = json.loads((saved / "data/manifest.json").read_bytes())["files"]
    assert all(row["commit"].startswith("format=TOWERR02 ") for row in rows)
    run("restore", saved, restored)
    for i in range(2):
        src, dst = restored / f"data/db.2.{i}", root / f"copied.2.{i}"
        out = subprocess.check_output([sys.argv[2], "copy", src, "1024", dst], timeout=10)
        assert b"copy verified" in out and b"TOWERR02" in out
    for target in (restored / "data/db", root / "copied"):
        with serve(str(target), **options) as (port, _):
            c = Client(port)
            assert c("GET", keys[0]) is None
            for key in keys[1:]:
                assert c("GET", key) == key + bytes([8]) * 7936
            assert int(c("PTTL", keys[1])[1:]) > 0
            c.close()


# Each owner sees separately sealed 1- and 2-page records. The first
# cleaner slice must merge them before the kill. Restore with packing off.
with tempfile.TemporaryDirectory() as name:
    root = Path(name)
    db, saved, restored = root / "ring", root / "backup", root / "restored"
    options = dict(shards=2, reactor=True, ring=True, pages=128)
    expected = {}
    groups = [[], []]
    for i in range(512):
        k = i.to_bytes(8, "little")
        if len(groups[owner(k)]) < 64:
            groups[owner(k)].append(k)
    with serve(str(db), **options, pack=True) as (port, p):
        c = Client(port)
        for group in groups:
            assert len(group) == 64
            for i, key in enumerate(group):
                value = key * (512 if i % 2 else 128)
                assert c("SET", key, value) == b"+OK"
                expected[key] = value
        deadline = time.monotonic() + 5
        while True:
            m = info(c)
            assert m[b"pack_reclaim"] == 1
            if all(m[f"reactor_{i}_ring_packed_pages_saved".encode()] >= 2 for i in range(2)):
                break
            assert time.monotonic() < deadline, m
            time.sleep(.005)
        for group in groups:
            assert c("SET", group[0], b"new") == b"+OK"
            expected[group[0]] = b"new"
            assert c("DEL", group[2]) == b":1"
            expected[group[2]] = None
        c.close()
        p.kill()
        p.wait(10)
    run("backup", db, saved)
    run("restore", saved, restored)
    with serve(str(restored / "data/db"), **options) as (port, _):
        c = Client(port)
        assert info(c)[b"pack_reclaim"] == 0
        for key, value in expected.items():
            assert c("GET", key) == value
        c.close()
