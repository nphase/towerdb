# SPDX-License-Identifier: BUSL-1.1
"""Reconcile stopped ring images with complete server replies, including a possible final SET per lane."""
import argparse
from collections import Counter
import hashlib
import json
import mmap
from pathlib import Path
import re
import subprocess

from cycle_ledger import expires, key_id, layout
from durable_report import check
from expiry_decisions import COUNT, KEYS, MISSES, ROW, WATCH, check_watched, event, pair


def write(slot):
    return (slot%20+slot//20)%20 in (0, 7, 14)


def next_writes(lengths):
    check(len(lengths) == 20 and all(type(n) is int and 0 < n < COUNT//20 for n in lengths),
          "incomplete lane schedule")
    # The client polls one outstanding exchange at a time per lane. A SET
    # without a completed reply could be durable, including in a group.
    result = {}
    for lane, length in enumerate(lengths):
        slot = 20*length+lane
        if write(slot):
            result[key_id(slot, KEYS)] = slot+1
    return result


def compare(expected, possible, actual, stop):
    counts = Counter()
    ambiguous = []
    check(all(0 <= k < len(expected) for k in actual), "unrecognized record")
    for k, (version, deadline) in enumerate(expected):
        value = actual.get(k)
        if k in possible:
            new = possible[k]
            if value is not None and value[0] == new:
                check((0 < value[1] <= stop+100) if expires(new) else not value[1],
                      "unresolved SET has wrong expiry")
                state = "new"
            elif value == (version, deadline):
                state = "previous"
            else:
                check(value is None and (0 < deadline <= stop or expires(new)),
                      "unexplained disappearance or stale version")
                state = "absent"
            ambiguous.append([k, version, new, state])
        elif value is None:
            check(0 < deadline <= stop, "missing live version")
            counts["absent"] += 1
        else:
            check(value == (version, deadline), "different value or deadline")
            counts["matched"] += 1
            counts["timed"] += deadline > 0
            counts["expired_present"] += 0 < deadline <= stop
    return dict(counts=dict(counts), ambiguous=ambiguous)


def history(raw):
    check(len(raw) == ROW.size*COUNT, "wrong decision trace length")
    owners = layout(KEYS)
    lengths = [0]*20
    records = [(0, 0)]*KEYS
    watched = {}
    writes = 0
    for row in ROW.iter_unpack(raw):
        if not row[-1]:
            continue
        lane = row[0]-1
        check(0 <= lane < 20 and row[1] == lengths[lane], "missing or repeated server reply")
        lengths[lane] += 1
        slot = row[1]*20+lane
        k = key_id(slot, KEYS)
        kind = event(row, slot, write(slot), owners[k])
        if slot in WATCH:
            watched[slot] = row
        if write(slot):
            records[k] = slot+1, row[22]
            writes += 1
        else:
            _, deadline = records[k]
            check((not kind.startswith("planned") or row[22] == deadline)
                  and (kind in MISSES) == (0 < deadline <= row[21]), "wrong read before client stop")
    check(set(watched) == set(WATCH), "capture stopped before the watched GET")
    return records, lengths, writes, pair(*WATCH, [watched[s] for s in WATCH])


def collect(path, reader):
    stop = json.loads((path/"stopped.json").read_text())
    check(stop["owners"] == 4 and stop["status"] == -9 and not (path/"expiry-verified.json").exists(),
          "expected interrupted four-owner trial")
    with (path/"expiry.bin").open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
        expected, lengths, writes, watched = history(data)
        digests = {"expiry.bin": hashlib.sha256(data).hexdigest()}
    for name in ("clocks", "client", "stopped.json", *(f"stopped.4.{i}" for i in range(4))):
        digests[name] = hashlib.sha256((path/name).read_bytes()).hexdigest()
    output = subprocess.check_output([reader, "inventory", path], text=True)
    actual = {}
    for line in output.splitlines():
        key, version, deadline = map(int, line.split())
        check(key not in actual, "duplicate key")
        actual[key] = (version, deadline)
    result = compare(expected, next_writes(lengths), actual, stop["stopped_ms"])
    return dict(**result, sha256=digests, lengths=lengths, writes=writes, watched=watched, indexed=len(actual))


def verify(row):
    lengths = row["lengths"]
    possible = next_writes(lengths)
    # Every block of 20 commands on a connection has three writes.
    writes = sum(3*(n//20)+sum(write(i*20+lane) for i in range(n%20))
                 for lane, n in enumerate(lengths))
    check(writes == row["writes"], "incorrect completed SET count")
    items = row["ambiguous"]
    check(len(possible) == len(items) and {k: v for k, _, v, _ in items} == possible,
          "incorrect uncertain writes")
    for key, version, new, state in items:
        check(state in ("previous", "new", "absent") and version < new and
              (not version or (write(version-1) and key_id(version-1, KEYS) == key))
              and (state != "absent" or expires(version) or expires(new)),
              "wrong unconfirmed write outcome")
    c = Counter(row["counts"])
    check(all(type(n) is int and n >= 0 for n in c.values())
          and c["matched"] + c["absent"] + len(items) == KEYS
          and c["matched"] + sum(item[-1] != "absent" for item in items) == row["indexed"]
          and c["expired_present"] <= c["timed"] <= c["matched"], "stopped inventory imbalance")
    check(set(row["sha256"]) == {"expiry.bin", "clocks", "client", "stopped.json",
                                  *(f"stopped.4.{i}" for i in range(4))}
          and all(re.fullmatch("[a-f0-9]{64}", s) for s in row["sha256"].values()), "bad image digests")
    check_watched(row["watched"])
    check(lengths[4] > row["watched"]["seq"], "incomplete watch lane")


def report(rows):
    check(len(rows) == 2 and all(rows[0]["sha256"][n] != rows[1]["sha256"][n] for n in
                               ("expiry.bin", "clocks", *(f"stopped.4.{i}" for i in range(4)))),
          "expected independent interruptions")
    print("| Stop | Replies sent | SET replies | Values matched | Timed among matched | "
          "Absent after deadline | Unresolved keys | Key 1,504 age ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for i, r in enumerate(rows, 1):
        verify(r)
        c = Counter(r["counts"])
        print(f'| {i} | {sum(r["lengths"]):,} | {r["writes"]:,} | {c["matched"]:,} | '
              f'{c["timed"]} | {c["absent"]} | {len(r["ambiguous"])} | {r["watched"]["wall_ms"]} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path, nargs="+")
    source.add_argument("--results", type=Path)
    cli.add_argument("--reader", type=Path, default=Path("build/expiry_replay"))
    args = cli.parse_args()
    if args.collect:
        for folder in args.collect:
            row = collect(folder, args.reader)
            verify(row)
            print(json.dumps(row, separators=(",", ":")), flush=True)
    else:
        report(list(map(json.loads, args.results.read_text().splitlines())))
