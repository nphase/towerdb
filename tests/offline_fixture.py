# SPDX-License-Identifier: BUSL-1.1
"""Compare an immutable replay with the Python witness on real sharded server files."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from network import Client, serve

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"tools"))
import capacity_journal as journal
import offline_live
from live_schedule import Versions
from powercheck import value

SERVER, CTL = sys.argv[1:]
SEED = bytes(range(32))


def run(root, shards, count, ring):
    prefix = root/"db"
    witness = root/"journal.db"
    first = 100_000_000_000-count
    with journal.journal(witness, create=True) as db:
        journal.save(db, journal.Progress(first, count, count, SEED, count))
    files = [root/f"db.{shards}.{i}" for i in range(shards)]
    args = ["file", prefix, str(shards), str(count)]
    options = dict(shards=shards, keys=count, ring=ring, reactor=ring, pages=2048, executable=SERVER)

    def hashes():
        return [hashlib.sha256(p.read_bytes()).digest() for p in [*files, witness]]

    def check(commands=0, ttl=0, *, mode=(), seed=SEED, fail=None, extra=""):
        plan = f"{first} {count} {commands} {ttl} {seed.hex()}{extra}\n"
        p = subprocess.run([CTL, *mode, "verify-live", *args], input=plan, capture_output=True,
                           text=True, timeout=60)
        assert seed.hex() not in p.stdout + p.stderr
        if fail is not None:
            assert p.returncode and not p.stdout and fail in p.stderr, (fail, p.stderr, p.stdout)
        else:
            assert p.returncode == 0 and len(p.stdout.splitlines()) == shards, p.stderr
            assert all(offline_live.ROW.fullmatch(line) for line in p.stdout.splitlines())

    def key(i):
        return (first+i).to_bytes(8, "little")

    def put(c, i, version=0, *suffix):
        assert c("SET", key(i), value(SEED, first+i, version+1), *suffix) == b"+OK"

    with serve(prefix, **options) as (port, _):
        c = Client(port)
        for i in range(count):
            put(c, i)
        check(fail="lock")
        c.close()
    original = hashes()
    cmd = [sys.executable, "-B", ROOT/"tools/offline_live.py", "file", prefix, witness,
           "--towerctl", CTL, "--keys", str(count), "--shards", str(shards)]
    out = subprocess.check_output(cmd, timeout=60)
    result = json.loads(out)
    assert result["checked"] == count and result["bitmap_bytes"] == 8*((count+63)//64)
    assert sum(r["persistent"] for r in result["owners"]) == count
    assert sum(r["scan_reads"] for r in result["owners"]) == 3*count
    check(seed=bytes(32), fail="wrong offline value")
    check(extra=" trailing", fail="invalid offline plan")
    check(1, fail="invalid offline plan")
    assert hashes() == original
    if not ring:
        wrong = ROOT/"docs/results/offline-live/native/stream.txt"
        p = subprocess.run([*cmd, "--stream", wrong], capture_output=True, timeout=60)
        assert p.returncode and not p.stdout and b"stream does not match" in p.stderr
        with journal.journal(witness) as db:
            journal.save(db, journal.Progress(first, count, count, SEED, 0))
        p = subprocess.run(cmd, capture_output=True, timeout=60)
        assert p.returncode and not p.stdout and b"incomplete journal" in p.stderr
        with journal.journal(witness) as db:
            db.execute("UPDATE progress SET done=population")
            db.commit()
        p = subprocess.run(cmd, capture_output=True, timeout=60)
        assert p.returncode and not p.stdout and b"checksum mismatch" in p.stderr
        return

    # Multiple wraps around the logical key permutation. Make one obsolete
    # value and one expired tombstone history per affected key.
    commands = 3_220
    versions = Versions(count, commands)
    expired, live = [], []
    with serve(prefix, **options) as (port, _):
        c = Client(port)
        for i in range(count):
            v = versions.version(i)
            if v and (v-1)//20 % 16 == 0:
                expired.append(i)
                assert c("DEL", key(i)) == b":1"
            else:
                live.append(i)
                put(c, i, v)
        c.close()
    assert expired and live
    changed = hashes()
    for mode in ((), ("--dense-index",), ("--compact-index",), ("--word-index",)):
        check(commands, 100, mode=mode)
    check(commands, 0, fail="missing offline value")
    assert hashes() == changed

    def alter(action):
        with serve(prefix, **options) as (port, _):
            c = Client(port)
            action(c)
            c.close()

    # All of these have valid storage checksums and newer descriptors.
    i = live[-1]
    alter(lambda c: put(c, i))
    check(commands, 100, fail="wrong offline value")
    alter(lambda c: put(c, i, versions.version(i), "PX", 60000))
    check(commands, 100, fail="unelapsed expiry")
    alter(lambda c: c("DEL", key(i)))
    check(commands, 100, fail="missing offline value")
    # Preserve the expected cardinality while substituting a wrong ID.
    alter(lambda c: c("SET", key(count), b"foreign"))
    check(commands, 100, fail="unexpected capacity ID")
    if shards > 1:
        files[0].rename(root/"tmp")
        files[1].rename(files[0])
        (root/"tmp").rename(files[1])
        check(commands, 100, fail="wrong owner")


for shards, count, ring in ((1, 65, False), (1, 20, True), (4, 140, True)):
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), shards, count, ring)
