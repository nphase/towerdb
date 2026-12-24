# SPDX-License-Identifier: BUSL-1.1
"""Exercise sealed interruptions against real ring files, including ambiguous expirations."""
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

from network import Client, serve

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"tools"))
import capacity_journal
import live_cut
from live_schedule import Versions, writes
import offline_live
from powercheck import value

SERVER, CTL = sys.argv[1:]


def seal(path, state, r, refused):
    n = state.count
    header = (f"keys={n} max_value_bytes=8192 clients=20 rate=1000 seconds=4 capacity=1 live_format=2 "
              f"live_first={state.first} max_key_bytes=8 write_keys={n} churn_ms=5 preload_owners=1 "
              "verify_preload=1 windows=1 stream_slots=16384 poll_workers=2")
    lines = [header, f"PRELOAD groups={(n+6)//7} elapsed_ns=1"]
    for lane in range(20):
        busy = int(lane == 0 and not refused)
        suffix = " refusal=3" if refused and not lane else ""
        lines.append(f"INTERRUPTED lane={lane} round={r} replies={r} sets={writes(lane, r)} "
                     f"pending={busy} attempted={busy*(20*r+1)}{suffix}")
    digest = sha256(state.seed).digest()
    lines.append("INTERRUPTED_END " + " ".join(
        f"seed{i}={int.from_bytes(digest[i*8:i*8+8], 'little')}" for i in range(4)))
    path.write_text("\n".join(lines)+"\n")
    args = SimpleNamespace(rate=1000, seconds=4, ttl_ms=5, sockets=20, read_seconds=0, due_sends=False)
    with path.open("r+b") as log:
        return live_cut.inspect(log, state, 1, sealing=args)


def run(root, n, r):
    first = 10**11-n
    state = capacity_journal.Progress(first, n, n, bytes(range(32)), n)
    witness, log, db = root/"journal", root/"log", root/"db"
    with capacity_journal.journal(witness, create=True) as conn:
        capacity_journal.save(conn, state)
    receipt = seal(log, state, r, False)
    cut = receipt["interrupted"]
    versions = Versions(n, 4000)
    confirmed = [versions.history(i, cut["prefix"], interrupted=True)[0] for i in range(n)]
    attempted = 20*r+1
    assert cut["pending"] == {0: attempted}
    options = dict(reactor=True, ring=True, keys=n, pages=2048, executable=SERVER)
    command = [sys.executable, "-B", ROOT/"tools/offline_live.py", "file", db, witness, "--cut", log,
               "--towerctl", CTL, "--keys", str(n), "--shards", "1", "--index", "dense"]

    def key(i):
        return (first+i).to_bytes(8, "little")

    def put(c, i, v, *opts):
        assert c("SET", key(i), value(state.seed, first+i, v+1), *opts) == b"+OK"

    def edit(i, v, *opts):
        with serve(db, **options) as (port, _):
            c = Client(port)
            if v is None:
                assert c("DEL", key(i)) == b":1"
            else:
                put(c, i, v, *opts)
            c.close()

    def expire_offline(v):
        # The reader must see a physical record which expired *after*
        # shutdown. If the live sweeper removes it, this tests absence
        # instead. Check the ordering, including time spent in shutdown.
        ttl = 1000
        with serve(db, **options) as (port, _):
            c = Client(port)
            start = time.monotonic_ns()
            put(c, 0, v, "PX", ttl)
            c.close()
        assert time.monotonic_ns()-start < ttl*1_000_000, "writer ran past the offline expiry"
        time.sleep(ttl/1000+.05)

    def check(physical=None, logical=None, *, error=None):
        source = root/"db.1.0"
        original = sha256(source.read_bytes()).digest()
        result = subprocess.run(command, text=True, capture_output=True, timeout=30)
        assert sha256(source.read_bytes()).digest() == original
        assert state.seed.hex() not in result.stderr + result.stdout
        if error:
            assert result.returncode and error in result.stderr and not result.stdout, result
            return
        assert result.returncode == 0, result.stderr
        report = json.loads(result.stdout)
        assert report["complete"] is False and report["sets"] == [sum(cut["prefix"])]
        expected = [] if not physical else [
            dict(offset=0, previous=confirmed[0], attempted=attempted, physical=physical, outcome=logical)]
        assert report["pending"] == expected, (n,r,report["pending"],expected)

    with serve(db, **options) as (port, _):
        c = Client(port)
        for i, v in enumerate(confirmed):
            if i and (not v or (v-1)//20 % 16):
                put(c, i, v)
        c.close()
    if r == 14:
        # Both versions are persistent. Missing or older bytes cannot be justified by an uncertain reply.
        check(error="missing offline value")
        edit(0, 0)
        check(error="wrong offline value")
        edit(0, confirmed[0])
        check("previous", "previous")
        edit(0, attempted)
        check("attempted", "attempted")
        edit(1, 0)
        check(error="wrong offline value")
        edit(1, confirmed[1])
        assert confirmed[1] and (confirmed[1]-1)//20 % 16
        raw = offline_live.cut_input(receipt).split()
        for index, bad in ((1, "1"), (2, "21"), (3, "1"), (4, "999"), (-2, "1"), (-1, "1"),
                           (-1, f"{attempted} trailing")):
            fields = raw.copy()
            fields[index] = bad
            plan = f"{first} {n} 4000 5 {state.seed.hex()} " + " ".join(fields)
            result = subprocess.run([CTL, "verify-live", "file", db, "1", str(n)], input=plan,
                                    text=True, capture_output=True, timeout=30)
            assert result.returncode and not result.stdout and state.seed.hex() not in result.stderr
        seal(log, state, r, True)
        check(error="wrong offline value")
        edit(0, confirmed[0])
        check()
        log.write_bytes(log.read_bytes()[:-1])
        check(error="invalid interruption checksum")
    elif r == 7:
        check("absent", "previous")
        edit(0, attempted)
        check("attempted", "attempted")
        edit(0, attempted, "PX", 60000)
        check(error="unexpected or unelapsed expiry")
    else:
        assert r == 80
        outcome = "indistinguishable" if n == 240 else "attempted"
        check("absent", outcome)
        edit(0, attempted, "PX", 60000)
        check(error="unexpected or unelapsed expiry")
        expire_offline(attempted)
        check("attempted", outcome)
        if n == 240:
            assert confirmed[0] == 1
            expire_offline(1)
            check("previous", outcome)


for count, stop in ((20, 14), (20, 7), (20, 80), (240, 80)):
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), count, stop)
