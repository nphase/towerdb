# SPDX-License-Identifier: BUSL-1.1
"""Keep one verified prefix across client failures on a protected TowerDB start."""
from bisect import bisect_left
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys

from capacity_plan import LIMIT, MASK, check

DEFAULT_STEP = 1 << 24


def arguments(parser):
    parser.add_argument("--scan-journal", type=Path,
                        help="checkpoint native verification on a single read-only server start")
    parser.add_argument("--scan-chunk-keys", type=int,
                        help=f"positions per checkpoint (default {DEFAULT_STEP})")


def configure(parser, args):
    if args.scan_journal is None:
        if args.scan_chunk_keys is not None:
            parser.error("--scan-chunk-keys requires --scan-journal")
        return
    if args.action not in ("verify", "verify-cut") or not args.native_verifier:
        parser.error("--scan-journal requires verification with --native-verifier")
    if args.scan_chunk_keys is None:
        args.scan_chunk_keys = DEFAULT_STEP
    if not 1 <= args.scan_chunk_keys <= LIMIT:
        parser.error("invalid --scan-chunk-keys")
    args.require_read_only = True


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(obj):
    return hashlib.sha256(encode(obj).encode("ascii")).digest()


def executable(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        while data := f.read(1 << 20):
            h.update(data)
    return h.hexdigest()


@contextmanager
def journal(path):
    # Only initialize files created by this invocation. An unrecognized
    # file (including an empty file) must never be adopted as a new cursor.
    try:
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
        fresh = True
    except FileExistsError:
        check(path.is_file() and not path.is_symlink() and path.stat().st_size > 0,
              "invalid scan journal file")
        fresh = False
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=rw", uri=True, timeout=0)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA locking_mode=EXCLUSIVE")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA fullfsync=ON")
        db.execute("BEGIN EXCLUSIVE")
        if fresh:
            db.execute("""CREATE TABLE scan_cursor (
                       id INTEGER PRIMARY KEY CHECK(id=1), binding BLOB NOT NULL,
                       done INTEGER NOT NULL, totals TEXT NOT NULL, checksum BLOB NOT NULL)""")
        else:
            check(db.execute("PRAGMA quick_check").fetchone() == ("ok",), "damaged scan journal")
        yield db, fresh


def save(db, binding, done, totals):
    body = encode(totals)
    checksum = digest([binding.hex(), done, body])
    db.execute("INSERT OR REPLACE INTO scan_cursor VALUES(1,?,?,?,?)", (binding, done, body, checksum))
    db.commit()


def restore(db, binding, count, step):
    rows = db.execute("SELECT id,binding,done,totals,checksum FROM scan_cursor LIMIT 2").fetchall()
    check(len(rows) == 1 and rows[0][0] == 1, "missing or duplicate scan cursor")
    _, stored, done, body, checksum = rows[0]
    check(stored == binding, "different read-only start, scan plan, verifier or expected data")
    check(type(done) is int and 0 <= done < count and done % step == 0 and
          isinstance(body, str) and checksum == digest([binding.hex(), done, body]),
          "invalid scan cursor or checksum")
    return done, json.loads(body)


def run(args, marker, count, owners, workers, plan, positions, names, task):
    """Position ranges are disjoint. Only their validated owner totals survive."""
    step = args.scan_chunk_keys
    check(isinstance(marker, str) and re.fullmatch("r[0-9a-f]{32}", marker) and
          1 <= count <= LIMIT and 1 <= step <= LIMIT and 1 <= owners <= 64 and 1 <= workers <= 64,
          "invalid protected scan plan")
    positions = sorted(positions)
    check(len(positions) == len(set(positions)) and all(0 <= p < count for p in positions),
          "invalid pending positions")
    binary = executable(args.native_verifier)
    binding = digest(["towerdb-scan-v1", marker, count, step, owners, workers, plan, positions,
                      names, binary])
    field = "checked" if "checked" in names else "keys"

    def validate(totals, start, stop):
        check(isinstance(totals, dict) and totals.keys() == set(names) and
              all(isinstance(v, list) and len(v) == owners and
                  all(type(n) is int and 0 <= n <= MASK for n in v) for v in totals.values()),
              "invalid per-owner scan counts")
        skipped = bisect_left(positions, stop) - bisect_left(positions, start)
        check(sum(totals["skipped"]) == skipped and sum(totals[field]) == stop-start-skipped,
              "incomplete verification range")
        if "id_sum" in totals:
            check(sum(totals["id_sum"]) & MASK == ((start+stop-1)*(stop-start)//2) & MASK,
                  "wrong ID sum in verification range")

    with journal(args.scan_journal) as (db, fresh):
        if fresh:
            save(db, binding, 0, {k: [0]*owners for k in names})
        done, total = restore(db, binding, count, step)
        validate(total, 0, done)
        reused = sum(total[field])
        for begin in range(done, count, step):
            end = min(count, begin+step)
            part = task(begin, end)
            check(executable(args.native_verifier) == binary, "native verifier changed during scan")
            validate(part, begin, end)
            for k in names:
                for i, n in enumerate(part[k]):
                    total[k][i] += n
                    if k in ("id_sum", "version_sum"):
                        total[k][i] &= MASK
            validate(total, 0, end)
            # Completion belongs to the outer verifier. It must still
            # resolve uncertain SETs, check DBSIZE and recheck the start.
            if end < count:
                save(db, binding, end, total)
                print(f"scan_checkpoint={end} population={count}", file=sys.stderr, flush=True)
    total["scan_resume"] = dict(chunk_keys=step, previous_positions=done, reused_checks=reused,
                                current_checks=count-reused)
    return total
