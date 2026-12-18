# SPDX-License-Identifier: BUSL-1.1
"""One durable, checksummed cursor for an exclusive initial population."""
from contextlib import contextmanager, closing
from dataclasses import dataclass
import hashlib
import os
import sqlite3

from powercheck import require

MAX_STEP = 1 << 20
MAGIC = b"SQLite format 3\0"


@dataclass(frozen=True)
class Progress:
    first: int
    count: int
    step: int
    seed: bytes
    done: int = 0

    def digest(self):
        require(all(type(n) is int for n in (self.first, self.count, self.step, self.done)) and
                1 <= self.step <= MAX_STEP and 0 <= self.done <= self.count and
                (self.done == self.count or self.done % self.step == 0) and
                isinstance(self.seed, bytes) and len(self.seed) == 32, "invalid capacity progress")
        header = f"towerdb-live-v1/{self.first}/{self.count}/{self.step}/{self.done}/"
        return hashlib.sha256(header.encode("ascii") + self.seed).digest()


@contextmanager
def journal(path, *, create=False, readonly=False):
    if create:
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    uri = path.resolve().as_uri() + ("?mode=ro" if readonly else "?mode=rw")
    with closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
        if not readonly:
            # Keep the writer lock between commits. A second loader must
            # never start reconciling while the first is sending writes.
            db.execute("PRAGMA locking_mode=EXCLUSIVE")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA fullfsync=ON")
            db.execute("BEGIN EXCLUSIVE")
        if create:
            db.execute("""CREATE TABLE progress (
                id INTEGER PRIMARY KEY CHECK(id=1), first_id INTEGER, population INTEGER,
                step INTEGER, seed BLOB, done INTEGER, digest BLOB)""")
        yield db


def save(db, state):
    db.execute("INSERT OR REPLACE INTO progress VALUES(1,?,?,?,?,?,?)",
               (state.first, state.count, state.step, state.seed, state.done, state.digest()))
    db.commit()


def read(db):
    rows = db.execute("SELECT first_id, population, step, seed, done, digest FROM progress LIMIT 2").fetchall()
    require(len(rows) == 1, "invalid capacity journal")
    state = Progress(*rows[0][:-1])
    require(state.digest() == rows[0][-1], "capacity progress checksum mismatch")
    return state
