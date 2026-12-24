#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Verify a fenced capacity fixture without starting a server or removing expired records."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time

import capacity_journal
from live_schedule import Versions
from powercheck import require
import stream_check

ROW = re.compile(r"owner=(\d+) format=(TOWER001|TOWERR02) generation=(\d+) pages=(\d+) indexed=(\d+) "
                 r"persistent=(\d+) retained=(\d+) absent=(\d+) replay_reads=(\d+) scan_reads=(\d+)")
FIELDS = ("owner", "format", "generation", "pages", "indexed", "persistent", "retained", "absent",
          "replay_reads", "scan_reads")


def inspect(path, state, owners):
    result = stream_check.verify(path, deadlines=True)
    plan = result["live"]
    require(plan["seed_sha256"] == hashlib.sha256(state.seed).hexdigest()
            and (plan["first"], plan["count"], plan["owners"]) == (state.first, state.count, owners),
            "stream does not match this journal or owner count")
    return result


def validate(rows, owners, count, commands, ttl_ms):
    require(len(rows) == owners and len({r["format"] for r in rows}) == 1, "wrong owner set")
    for i, r in enumerate(rows):
        require(r.keys() == set(FIELDS) and r["owner"] == i and r["format"] in ("TOWER001", "TOWERR02")
                and all(type(r[k]) is int and r[k] >= 0 for k in FIELDS if k != "format")
                and r["generation"] and r["persistent"] + r["retained"] == r["indexed"]
                and r["scan_reads"] <= r["pages"] <= r["scan_reads"] + (2 if r["format"] == "TOWERR02" else 0)
                and r["replay_reads"] >= r["scan_reads"] + 2, "invalid offline counters")
    expired = Versions(count, commands).coverage(ttl_ms)["expired"] if commands else 0
    require(sum(r["persistent"] for r in rows) == count-expired
            and sum(r["retained"]+r["absent"] for r in rows) == expired, "incomplete logical coverage")


def scan(witness, stream, *, kind, source, shards, keys, index="standard", towerctl="./towerctl", prefix=()):
    with capacity_journal.journal(witness, readonly=True) as db:
        state = capacity_journal.read(db)
        require(1 <= shards <= 64 and 1 <= keys <= 100_000_000_000 and
                state.done == state.count <= keys*shards and 0 <= state.first <= 100_000_000_000-state.count,
                "incomplete journal or invalid geometry")
        commands = ttl_ms = 0
        digest = None
        if stream is not None:
            result = inspect(stream, state, shards)
            commands = result["live"]["commands"]
            ttl_ms = result["live"]["ttl_ms"]
            digest = result["digest"]
            if ttl_ms:
                time.sleep(ttl_ms/1000 + .01)
        args = [*prefix, towerctl]
        if index != "standard":
            args.append("--"+index+"-index")
        args.extend(["verify-live", kind, source, str(shards), str(keys)])
        plan = f"{state.first} {state.count} {commands} {ttl_ms} {state.seed.hex()}\n"
        output = subprocess.check_output(args, input=plan, text=True)
        rows = []
        for line in output.splitlines():
            match = ROW.fullmatch(line)
            require(match, "invalid offline output")
            rows.append({k: v if k == "format" else int(v) for k, v in zip(FIELDS, match.groups())})
        validate(rows, shards, state.count, commands, ttl_ms)
        return dict(first=state.first, checked=state.count, commands=commands, ttl_ms=ttl_ms, digest=digest,
                    seed_sha256=hashlib.sha256(state.seed).hexdigest(), index=index,
                    bitmap_bytes=8*((state.count+63)//64), owners=rows)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("kind", choices=("file", "tcp", "pcie", "set"))
    p.add_argument("source", help="server file prefix, SPDK transport, or NVMe set map")
    p.add_argument("witness", type=Path, help="complete SQLite capacity journal")
    p.add_argument("--stream", type=Path, help="completed live_churn.py log, omit only before churn")
    p.add_argument("--towerctl", default="./towerctl")
    p.add_argument("--keys", type=int, required=True, help="replay capacity per owner")
    p.add_argument("--shards", type=int, required=True)
    p.add_argument("--index", choices=("standard", "compact", "dense"), default="standard")
    try:
        report = scan(**vars(p.parse_args()))
    except (OSError, sqlite3.Error, subprocess.SubprocessError, KeyError, ValueError) as error:
        sys.exit(f"offline verification failed: {error}")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
