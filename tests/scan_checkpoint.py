# SPDX-License-Identifier: BUSL-1.1
"""Check range arithmetic and client failure without allocating the full population."""
import argparse
from contextlib import closing, redirect_stderr
from io import StringIO
from pathlib import Path
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
import scan_journal as journal
from live_schedule import Versions
from native_scan import SPARSE, coverage

COUNT, STEP = 100_000_000_000, (1 << 35)+11
MASK = (1 << 64)-1
MARKER = "r"+"a"*32
PENDING = (0, STEP-1, STEP, COUNT-1)
OWNERS = 64


def reject(fn, *args, errors=(ValueError,)):
    try:
        fn(*args)
    except errors:
        return
    raise AssertionError("accepted invalid recovery cursor")


def part(first, end):
    # Synthetic striping tests only the cursor, not database placement.
    rows = []
    for owner in range(OWNERS):
        low = first + (owner-first)%OWNERS
        n = (end-low+OWNERS-1)//OWNERS
        skipped = sum(first <= k < end and k%OWNERS == owner for k in PENDING)
        ids = n*(2*low+(n-1)*OWNERS)//2
        rows.append(f"{owner} {n-skipped} {n} {skipped} {(n-skipped+6)//7} "
                    f"{ids & MASK} {(n << 43) & MASK}")
    return coverage("\n".join(rows).encode(), end-first, OWNERS, 4, end-first,
                    sum(first <= k < end for k in PENDING), (end-first) << 43, first=first)


def run(path, task, marker=MARKER, step=STEP, plan="fixture", workers=4, binary=__file__):
    args = argparse.Namespace(scan_journal=path, scan_chunk_keys=step, native_verifier=binary)
    return journal.run(args, marker, COUNT, OWNERS, workers, plan, PENDING, SPARSE, task)


if sys.argv[1:] and sys.argv[1] == "--interrupt":
    def stop(first, end):
        if first == STEP:
            os.kill(os.getpid(), signal.SIGKILL)
        return part(first, end)
    run(Path(sys.argv[2]), stop)
    raise AssertionError("missing interruption")


parser = argparse.ArgumentParser()
journal.arguments(parser)
for command, native, flags in (("verify", "v", ["--scan-chunk-keys", "5"]),
                               ("verify", None, ["--scan-journal", "p"]),
                               ("run", "v", ["--scan-journal", "p"]),
                               ("verify", "v", ["--scan-journal", "p", "--scan-chunk-keys", "0"])):
    args = parser.parse_args(flags)
    args.action, args.native_verifier = command, native
    with redirect_stderr(StringIO()):
        reject(journal.configure, parser, args, errors=(SystemExit,))

for n in (20, 140, 380, 100_000_000_000):
    schedule = Versions(n, 3200)
    for i in [0, 1, 19, n//2, n-1]:
        q, lane = divmod(i, 20)
        offset = (q*schedule.stride+31337*lane)%schedule.width*20+lane
        assert schedule.scan_position(offset) == i

with tempfile.TemporaryDirectory() as temp:
    root = Path(temp)
    path = root/"cursor"
    process = subprocess.run([sys.executable, "-B", __file__, "--interrupt", path],
                             capture_output=True, timeout=20)
    assert process.returncode == -signal.SIGKILL and f"scan_checkpoint={STEP} ".encode() in process.stderr
    assert path.stat().st_mode & 0o077 == 0
    calls = []

    def record(first, end):
        calls.append((first, end))
        return part(first, end)

    reject(run, path, record, None)
    reject(run, path, record, MARKER.replace("a","b"))
    reject(run, path, record, MARKER, STEP-1)
    reject(run, path, record, MARKER, STEP, "different")
    reject(run, path, record, MARKER, STEP, "fixture", 5)
    reject(run, path, record, MARKER, STEP, "fixture", 4, journal.__file__)
    assert not calls

    def incomplete(first, end):
        assert first == STEP
        reject(run, path, record, errors=(sqlite3.OperationalError,))
        row = part(first, end)
        row["checked"][0] -= 1
        return row

    reject(run, path, incomplete)
    binary = root/"verifier"
    binary.write_bytes(Path(__file__).read_bytes())

    def replace_binary(first, end):
        assert first == STEP
        binary.write_bytes(b"new version")
        return part(first, end)

    reject(run, path, replace_binary, MARKER, STEP, "fixture", 4, binary)
    result = run(path, record)
    assert calls == [(STEP, 2*STEP), (2*STEP, COUNT)]
    assert result.pop("scan_resume") == dict(chunk_keys=STEP, previous_positions=STEP,
                                            reused_checks=STEP-2, current_checks=COUNT-STEP+2)
    expected = part(0, COUNT)
    for k in set(SPARSE)-{"batches"}:
        assert result[k] == expected[k]
    calls.clear()
    again = run(path, record)
    assert calls == [(2*STEP, COUNT)] and again.pop("scan_resume")["reused_checks"] == 2*STEP-3
    assert again == result
    with closing(sqlite3.connect(path)) as db:
        db.execute("UPDATE scan_cursor SET done=0")
        db.commit()
    reject(run, path, record)
    foreign = root/"other"
    foreign.write_bytes(b"unrecognized data")
    reject(run, foreign, record, errors=(sqlite3.DatabaseError,))
    assert foreign.read_bytes() == b"unrecognized data"
    empty = root/"empty"
    empty.touch()
    reject(run, empty, record)
    assert empty.stat().st_size == 0
    print("verified synthetic 100B cursor, 64 counters, interrupted client, replay, final range and invalid journals")
