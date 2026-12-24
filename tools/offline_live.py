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
import live_cut
from cycle_ledger import shard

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


def validate_rows(rows, owners, count):
    require(len(rows) == owners and len({r["format"] for r in rows}) == 1, "wrong owner set")
    for i, r in enumerate(rows):
        require(r.keys() == set(FIELDS) and r["owner"] == i and r["format"] in ("TOWER001", "TOWERR02")
                and all(type(r[k]) is int and r[k] >= 0 for k in FIELDS if k != "format")
                and r["generation"] and r["persistent"] + r["retained"] == r["indexed"]
                and r["scan_reads"] <= r["pages"] <= r["scan_reads"] + (2 if r["format"] == "TOWERR02" else 0)
                and r["replay_reads"] >= r["scan_reads"] + 2, "invalid offline counters")
    require(sum(r["indexed"] + r["absent"] for r in rows) == count, "incomplete logical coverage")


def validate(rows, owners, count, commands, ttl_ms):
    validate_rows(rows, owners, count)
    expired = Versions(count, commands).coverage(ttl_ms)["expired"] if commands else 0
    require(sum(r["persistent"] for r in rows) == count-expired
            and sum(r["retained"]+r["absent"] for r in rows) == expired, "incomplete logical coverage")


def cut_input(receipt):
    cut, live = receipt["interrupted"], receipt["live"]
    fields = [int(live["format"] == 5), live["sockets"], cut["acknowledged_sets"],
              *cut["prefix"], len(cut["pending"])]
    for off, version in sorted(cut["pending"].items()):
        fields.extend((off, version))
    return "CUT " + " ".join(map(str, fields)) + "\n"


def cut_counts(report, receipt, *, classify=False):
    """Independently resolve every ambiguous ID, including retained expired bytes."""
    live, cut = receipt["live"], receipt["interrupted"]
    n, rows = live["owners"], report["owners"]
    require(report["complete"] is receipt["complete"] is False and report["live"] == live
            and "deadlines" not in report and "turnover" not in report
            and report["witness_sha256"] == receipt["witness_sha256"]
            and report["checked"] == live["count"] and report["seed_sha256"] == live["seed_sha256"]
            and all(report[k] == live[k] for k in ("first", "ttl_ms", "commands"))
            and report["acknowledged_sets"] == cut["acknowledged_sets"], "different interrupted stream")
    validate_rows(rows, n, live["count"])
    counts = dict(keys=[r["indexed"] + r["absent"] for r in rows],
                  persistent=[r["persistent"] for r in rows],
                  expired=[r["retained"] + r["absent"] for r in rows],
                  sets=report["sets"], changed=report["changed"])
    require(len(counts["sets"]) == len(counts["changed"]) == n
            and all(type(s) is type(c) is int and 0 <= c <= min(s, k) and bool(c) == bool(s)
                    for s, c, k in zip(counts["sets"], counts["changed"], counts["keys"]))
            and sum(counts["sets"]) == cut["acknowledged_sets"], "invalid interrupted SET counts")
    outcomes = ("previous", "attempted", "indistinguishable")
    for name in outcomes:
        counts["pending_"+name] = [0]*n
    schedule = Versions(live["count"], live["commands"], first=live["first"],
                        owner_lanes=n if live["format"] == 5 else 0)
    possible = {int(k): v for k, v in cut["pending"].items()}
    require([a["offset"] for a in report["pending"]] == sorted(possible), "wrong unresolved IDs")
    remaining = [r.copy() for r in rows]

    def logical(v):
        return None if live["ttl_ms"] and v and (v-1)//20 % 16 == 0 else v

    for a in report["pending"]:
        off = a["offset"]
        previous, _, _ = schedule.history(off, cut["prefix"], interrupted=True)
        attempted = possible[off]
        require((a["previous"], a["attempted"]) == (previous, attempted)
                and a["physical"] in ("previous", "attempted", "absent"), "wrong interrupted version")
        owner = shard((live["first"]+off).to_bytes(8, "little"), n)
        missing = a["physical"] == "absent"
        actual = None if missing else logical(a[a["physical"]])
        outcome = live_cut.classify(actual, logical(previous), logical(attempted))
        require(outcome in outcomes and (classify or a.get("outcome") == outcome), "invalid interrupted outcome")
        if classify:
            a["outcome"] = outcome
        field = "absent" if missing else "retained" if actual is None else "persistent"
        remaining[owner][field] -= 1
        require(remaining[owner][field] >= 0, "pending records exceed owner count")
        counts["pending_"+outcome][owner] += 1
    require(all(sum(counts["pending_"+k][i] for k in outcomes) == row["pending_sets"]
                for i, row in enumerate(cut["by_owner"])), "wrong unresolved owners")
    return counts


def compare_cut(report, online):
    counts = cut_counts(report, online)
    require(online["checked"] == report["checked"] and "deadlines" not in online and "turnover" not in online
            and online["owner_counts"] == dict(counts, observed_keys=counts["persistent"])
            and online["persistent"] == sum(counts["persistent"]) and online["expired"] == sum(counts["expired"])
            and all(online[k] == sum(v) for k, v in counts.items() if k.startswith("pending_")),
            "offline and restarted counts disagree")
    require(online["pending_outcomes"] == [dict(offset=a["offset"], outcome=a["outcome"])
                                           for a in report["pending"]], "different outcome for pending SET")


def scan(witness, stream=None, *, cut=None, kind, source, shards, keys, index="standard", towerctl="./towerctl",
         prefix=()):
    require(stream is None or cut is None, "choose a completed stream or an interruption")
    with capacity_journal.journal(witness, readonly=True) as db:
        state = capacity_journal.read(db)
        require(1 <= shards <= 64 and 1 <= keys <= 100_000_000_000 and
                state.done == state.count <= keys*shards and 0 <= state.first <= 100_000_000_000-state.count,
                "incomplete journal or invalid geometry")
        commands = ttl_ms = 0
        digest = None
        if cut is not None or stream is not None:
            if cut is not None:
                with cut.open("rb") as log:
                    result = live_cut.inspect(log, state, shards)
            else:
                result = inspect(stream, state, shards)
                digest = result["digest"]
            commands = result["live"]["commands"]
            ttl_ms = result["live"]["ttl_ms"]
            if ttl_ms:
                time.sleep(ttl_ms/1000 + .01)
        args = [*prefix, towerctl]
        if index != "standard":
            args.append("--"+index+"-index")
        args.extend(["verify-live", kind, source, str(shards), str(keys)])
        plan = f"{state.first} {state.count} {commands} {ttl_ms} {state.seed.hex()}\n"
        if cut is not None:
            plan += cut_input(result)
        output = subprocess.check_output(args, input=plan, text=True)
        rows, sets, changed, pending = [], [], [], []
        lines = output.splitlines()
        require(cut is not None or len(lines) == shards, "unexpected offline details")
        for line in lines[:shards]:
            if cut is not None:
                line, _, suffix = line.partition(" sets=")
                detail = re.fullmatch(r"(\d+) changed=(\d+)", suffix)
                require(detail, "missing interrupted SET counts")
                sets.append(int(detail[1]))
                changed.append(int(detail[2]))
            match = ROW.fullmatch(line)
            require(match, "invalid offline output")
            rows.append({k: v if k == "format" else int(v) for k, v in zip(FIELDS, match.groups())})
        report = dict(first=state.first, checked=state.count, commands=commands, ttl_ms=ttl_ms,
                      seed_sha256=hashlib.sha256(state.seed).hexdigest(), index=index,
                      bitmap_bytes=8*((state.count+63)//64), owners=rows)
        if cut is None:
            validate(rows, shards, state.count, commands, ttl_ms)
            return dict(report, digest=digest)
        for line in lines[shards:]:
            match = re.fullmatch(r"pending=(\d+) previous=(\d+) attempted=(\d+) physical=(\w+)", line)
            require(match, "invalid pending SET")
            pending.append(dict(offset=int(match[1]), previous=int(match[2]), attempted=int(match[3]),
                                physical=match[4]))
        report.update(live=result["live"], complete=False, witness_sha256=result["witness_sha256"],
                      acknowledged_sets=result["interrupted"]["acknowledged_sets"], sets=sets, changed=changed,
                      pending=pending)
        cut_counts(report, result, classify=True)
        return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("kind", choices=("file", "tcp", "pcie", "set"))
    p.add_argument("source", help="server file prefix, SPDK transport, or NVMe set map")
    p.add_argument("witness", type=Path, help="complete SQLite capacity journal")
    logs = p.add_mutually_exclusive_group()
    logs.add_argument("--stream", type=Path, help="completed live_churn.py log")
    logs.add_argument("--cut", type=Path, help="sealed interruption log from live_churn.py")
    p.add_argument("--towerctl", default="./towerctl")
    p.add_argument("--keys", type=int, required=True, help="replay capacity per owner")
    p.add_argument("--shards", type=int, required=True)
    p.add_argument("--index", choices=("standard", "compact", "dense", "word"), default="standard")
    try:
        report = scan(**vars(p.parse_args()))
    except (OSError, sqlite3.Error, subprocess.SubprocessError, KeyError, ValueError) as error:
        sys.exit(f"offline verification failed: {error}")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
