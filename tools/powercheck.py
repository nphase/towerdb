# SPDX-License-Identifier: BUSL-1.1
"""Record a client-side witness for a disposable durable TowerDB power-loss drill."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import sys

from recovery_reads import EXPIRY_WAIT_MS, check_population, scan


def key(seed, slot):
    return hashlib.shake_256(seed + b"key" + slot.to_bytes(8, "little")).digest(256)


def value(seed, slot, seq):
    return hashlib.shake_256(seed + b"value" + slot.to_bytes(8, "little") +
                             seq.to_bytes(8, "little")).digest(8192)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def ledger(path, create):
    if create:
        # Never replace the witness for a previous run.
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(fd)
    db = sqlite3.connect(path.resolve().as_uri() + ("?mode=rw" if create else "?mode=ro"), uri=True)
    if create:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA fullfsync=ON")
    return db


def write(client, path, slots, count):
    require(client.info().get("durability") == "durable", "expected durable acknowledgments")
    require(client.dbsize() == 0, "drill requires an empty, isolated fixture")
    require(1 <= slots <= count <= 10000000, "require 1 <= keys <= writes <= 10000000")
    seed = secrets.token_bytes(32)
    db = ledger(path, True)
    try:
        db.execute("CREATE TABLE run (seed BLOB, slots INTEGER, writes INTEGER)")
        db.execute("CREATE TABLE events (seq INTEGER PRIMARY KEY, ack INTEGER NOT NULL)")
        with db:
            db.execute("INSERT INTO run VALUES (?,?,?)", (seed, slots, count))
        for seq in range(1, count + 1):
            slot = (seq - 1) % slots
            with db:
                db.execute("INSERT INTO events VALUES (?,0)", (seq,))
            require(client.set(key(seed, slot), value(seed, slot, seq)) is True, "SET failed")
            with db:
                db.execute("UPDATE events SET ack=1 WHERE seq=?", (seq,))
            if seq == 1 or seq % 1000 == 0:
                print(f"recorded={seq}", flush=True)
        print(f"recorded={count} workload finished", flush=True)
    finally:
        db.close()


def verify(client, path):
    require(client.info().get("durability") == "durable", "expected durable acknowledgments")
    db = ledger(path, False)
    try:
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "damaged witness")
        (seed, slots, count), = db.execute("SELECT seed,slots,writes FROM run")
        require(len(seed) == 32 and 1 <= slots <= count <= 10000000, "invalid drill geometry")
        issued = acked = 0
        for seq, ack in db.execute("SELECT seq,ack FROM events ORDER BY seq"):
            require(issued == acked and issued + 1 == seq <= count and ack in (0, 1),
                    "invalid witness sequence")
            issued = seq
            acked += ack
        require(acked > 0, "no recorded acknowledgments")
        # Only the last issued write can have an unknown outcome. Recompute
        # exact expected bytes for each slot without storing the payloads.
        keys = (key(seed, slot) for slot in range(min(issued, slots)))
        present = 0
        for slot, got in enumerate(scan(client, keys)):
            present += got is not None
            seq = issued - (issued - 1 - slot) % slots
            if got == value(seed, slot, seq):
                continue
            if seq > acked:
                previous = value(seed, slot, seq - slots) if seq > slots else None
                if got == previous:
                    continue
            raise ValueError(f"recovery mismatch slot={slot} last_issue={seq} recorded={acked}")
        # Only an unresolved first insertion may be absent. The byte
        # checks above establish which of its two outcomes we observed.
        check_population(client, present, present, 0)
        print(f"verified_keys={min(issued, slots)} recorded={acked} unresolved={issued - acked}")
    finally:
        db.close()


def connect(args, *, socket_timeout=5):
    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry
    secret = os.environ.get("TOWER_PASSWORD")
    if not secret:
        raise ValueError("set TOWER_PASSWORD")
    return redis.Redis(
        host=args.host, port=args.port, password=secret, socket_timeout=socket_timeout,
        socket_connect_timeout=5, retry=Retry(NoBackoff(), 0),
        ssl=True, ssl_check_hostname=True, ssl_cert_reqs="required",
        ssl_ca_certs=str(args.certs / "server-ca.crt"),
        ssl_certfile=str(args.certs / "client.crt"),
        ssl_keyfile=str(args.certs / "client.key"))


def main():
    import redis
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=["write", "verify", "verify-stream"])
    cli.add_argument("ledger", type=Path)
    cli.add_argument("host", help="private host matching the server certificate")
    cli.add_argument("port", type=int)
    cli.add_argument("certs", type=Path, help="directory with server-ca.crt, client.crt and client.key")
    cli.add_argument("--keys", type=int, default=2048)
    cli.add_argument("--writes", type=int, default=100000)
    cli.add_argument("--exact-population", action="store_true",
                     help="verify-stream only, require a dedicated population with no other keys")
    cli.add_argument("--expiry-wait-ms", type=int,
                     help="time allowed for stale expiry entries with --exact-population (default 5000)")
    args = cli.parse_args()
    if args.exact_population and args.action != "verify-stream":
        cli.error("--exact-population requires verify-stream")
    if args.expiry_wait_ms is not None and (not args.exact_population or args.expiry_wait_ms < 0):
        cli.error("--expiry-wait-ms requires --exact-population and a nonnegative delay")
    with connect(args) as client:
        if args.action == "write":
            write(client, args.ledger, args.keys, args.writes)
        elif args.action == "verify-stream":
            from stream_check import verify as verify_stream
            wait_ms = None
            if args.exact_population:
                wait_ms = EXPIRY_WAIT_MS if args.expiry_wait_ms is None else args.expiry_wait_ms
            print(json.dumps(verify_stream(args.ledger, client, population_wait_ms=wait_ms), sort_keys=True))
        else:
            verify(client, args.ledger)


if __name__ == "__main__":
    try:
        main()
    except (OSError, sqlite3.Error, redis.RedisError, KeyError, ValueError) as error:
        sys.exit(f"drill stopped: {error}")
