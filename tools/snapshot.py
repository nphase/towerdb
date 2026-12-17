# SPDX-License-Identifier: BUSL-1.1
"""Back up a stopped file set or SPDK namespace and restore into new files."""
import argparse
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile


def directory_sync(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def locked(stack, path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError(f"{path} is not a regular file")
    handle = stack.enter_context(os.fdopen(fd, "rb"))
    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return handle


def fingerprint(target):
    # Include unused banks and padding in the manifest.
    digest = hashlib.sha256()
    with target.open("rb") as saved:
        size = os.fstat(saved.fileno()).st_size
        while chunk := saved.read(1024 * 1024):
            digest.update(chunk)
        if saved.tell() != size:
            raise ValueError("shard length changed")
    return dict(bytes=size, sha256=digest.hexdigest())


def copy(source, target):
    digest = hashlib.sha256()
    size = os.fstat(source.fileno()).st_size
    with target.open("xb") as dest:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
            if chunk.count(0) == len(chunk):
                dest.seek(len(chunk), os.SEEK_CUR)
            else:
                dest.write(chunk)
        if dest.tell() != size:
            raise ValueError("shard length changed")
        dest.truncate(size)
        dest.flush()
        os.fsync(dest.fileno())
    row = fingerprint(target)
    if row != dict(bytes=size, sha256=digest.hexdigest()):
        raise ValueError("shard copy mismatch")
    return row


def transfer(args):
    restore = args.operation == "restore"
    export = args.operation in ("backup-tcp", "backup-pcie")
    db = args.source / "data/db" if restore else args.source
    out = args.destination
    with ExitStack() as stack:
        manifest = locked(stack, args.source / "data/manifest.json") if restore else None
        if not export:
            sources = [locked(stack, f"{db}.{args.shards}.{i}") for i in range(args.shards)]
            sizes = {os.fstat(f.fileno()).st_size for f in sources}
            if len(sizes) != 1 or next(iter(sizes)) % 4096:
                raise ValueError("inconsistent shard geometry")
        # Never merge a partial copy with an old one. Only the complete data/
        # directory gets the final name, after every lock and check succeeds.
        out.mkdir(mode=0o700)
        directory_sync(out.parent)
        with tempfile.TemporaryDirectory(dir=out) as name:
            stage = Path(name)
            if export:
                # The exporter creates private sparse files and closes every
                # handle before we independently replay and hash each image.
                command = args.operation.replace("backup-", "export-")
                subprocess.run([args.towerctl, command, args.source, str(args.shards),
                                stage / "db"], check=True)
            entries = []
            for i in range(args.shards):
                target = stage / f"db.{args.shards}.{i}"
                row = fingerprint(target) if export else copy(sources[i], target)
                commit = subprocess.check_output([args.towerctl, "verify", target, str(args.keys)],
                                                  text=True).strip()
                if not re.fullmatch(r"format=TOWER(?:001|R02) generation=\d+ pages=\d+ indexed=\d+", commit):
                    raise ValueError("unexpected towerctl output")
                if entries and entries[0]["commit"].split()[0] != commit.split()[0]:
                    raise ValueError("inconsistent shard formats")
                entries.append(dict(id=i, commit=commit, **row))
            sizes = {row["bytes"] for row in entries}
            if len(sizes) != 1 or next(iter(sizes)) % 4096:
                raise ValueError("inconsistent output geometry")
            record = dict(schema=1, keys=args.keys, shards=args.shards, files=entries)
            data = (json.dumps(record, sort_keys=True, indent=2) + "\n").encode()
            if manifest:
                # The input manifest supplies neither file names nor allocation limits.
                if manifest.read(len(data) + 1) != data:
                    raise ValueError("backup manifest mismatch")
            else:
                with (stage / "manifest.json").open("xb") as file:
                    file.write(data)
                    file.flush()
                    os.fsync(file.fileno())
            directory_sync(stage)
            stage.rename(out / "data")
            directory_sync(out)
        print(f"{args.operation} verified {args.shards} shards, {args.keys} keys per shard, "
              f"{sizes.pop() // 4096} pages per shard at {out / 'data/db'}")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("operation", choices=("backup", "backup-tcp", "backup-pcie", "restore"))
    cli.add_argument("source", help="stopped file prefix, explicit SPDK transport, or backup directory")
    cli.add_argument("destination", type=Path, help="new directory under an existing trusted parent")
    cli.add_argument("--towerctl", required=True, help="path to the towerctl binary")
    cli.add_argument("--keys", type=int, required=True, help="original per-shard capacity")
    cli.add_argument("--shards", type=int, required=True, help="original shard count")
    args = cli.parse_args()
    if not 1 <= args.keys <= 100_000_000_000 or not 1 <= args.shards <= 64:
        cli.error("invalid keys or shard count")
    if args.operation in ("backup", "restore"):
        args.source = Path(args.source)
    os.umask(0o077)
    try:
        transfer(args)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"{args.operation} failed: {error}")
