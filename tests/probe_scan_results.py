# SPDX-License-Identifier: BUSL-1.1
"""Check bounded overwrite comparisons and cross-runtime interruption receipts."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from probe_scan_report import Entry, measured, opportunities, pending_reads, window
from reclaim_reads_report import compare, probe_counts


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent scan evidence")


def read(key):
    return Entry(1, 12, 1, key, False, 0, 0)


def write(key):
    return Entry(2, 13, 2, key, False, 0, 0)


rows = [read(b"pre"), write(b"follower"), read(b"leader"), read(b"follower"),
        read(b"other"), write(b"barrier")._replace(timed=True), read(b"late")]
assert pending_reads(rows, b"leader", 4, 10, 8) == dict(front=1, front_ns=6, scan=1, scan_ns=6)
assert pending_reads(rows, b"leader", 4, 10, 2) == dict(front=1, front_ns=6)
assert not pending_reads([read(b"leader")]*16 + [read(b"other")], b"leader", 4, 10, 8)
probe = Entry(2, 3, 2, b"leader", False, 4, 10)
# Exclude a probe with an unknown queue at a capture boundary.
assert not window([probe, read(b"pre")], 5, 12, 8)["waiting"]
assert window([probe, read(b"pre")], 4, 12, 8)["front_ns"] == 6

folder = repo/"docs/results/reclaim-reads/probe-scan"
doc = (repo/"docs/probe-scan.md").read_text()
assert "\n".join(opportunities(folder.parent)) in doc
assert "\n".join(measured(folder, "QSSQ")) in doc
trials = compare(folder, "QSSQ", settled=True)
assert all((t["keys"], t["seconds"], t["gets"], t["sets"]) == (16000, 60, 153000, 27000)
           and t["missed"] == 60 for t in trials)
assert [t["probe"]["scanned"] for t in trials] == [0, 662, 283, 0]
for t in trials:
    cold = json.loads((folder/t["trial"]/"verified.json").read_text())["recovered"]
    assert (cold["checked"], cold["persistent"], cold["expired"]) == (16000, 15001, 999)
assert sum(t["late"] for t in trials if t["trial"].endswith("-Q")) == 156538
assert sum(t["late"] for t in trials if t["trial"].endswith("-S")) == 185042
bad = json.loads((folder/"2-S/verified.json").read_text())
reject(probe_counts, bad, "Q", trials[1])
for field, value in (("ring_probe_scan_checks", 1000000), ("ring_probe_scan_gets", 10000),
                     ("ring_queued_probe_reads", 10000), ("gets_during_probe", -1)):
    changed = deepcopy(bad)
    changed["probe"]["owners"][0][field] = value
    reject(probe_counts, changed, "S", trials[1])

lines = (folder/"socket.txt").read_text().splitlines()
socket_rows = []
for n in (1, 2):
    group = [line.split() for line in lines if line.startswith(f"PROBE_SCAN {n} ")]
    assert len(group) == 4 and f"RECOVERED {n} 4" in lines
    for i, (_, _, runtime, policy, first, safe, end, count) in enumerate(group):
        enabled = i in (1, 2)
        assert runtime == ("seastar" if n == 1 and i >= 2 else "native")
        assert policy == ("probe-scan" if enabled else "probes") and int(count) == int(enabled)
        assert 120000000 <= int(first) <= int(safe) <= int(end)
        socket_rows.append(f"| {n} | {runtime} | {policy} | {int(safe)/1e6:.3f} |")
assert "\n".join(socket_rows) in doc
assert len(lines) == 13 and lines.count("format=TOWERR02 generation=6 pages=18 indexed=2") == 2
assert lines.count("format=TOWERR02 generation=1 pages=0 indexed=0") == 1

receipts = [json.loads(line) for line in (folder/"cuts.jsonl").read_text().splitlines()]
assert len(receipts) == 8
cut_rows = []
for i, row in enumerate(receipts):
    n = 1 + i//4
    seastar = n == 1 and i%2 == 1
    ack = i%4 in (0, 3)
    assert (row["owners"], row["trial"]) == (n, i%4+1)
    assert row["seastar"] is seastar and row["reopen_seastar"] is (n == 1 and not seastar)
    assert row["stable"] is True and row["checked"] == 3
    assert 120000000 <= row["read_ns"] <= row["stop_ns"]
    assert (row["acked"], row["unresolved"]) == ((2, 0) if ack else (0, 2))
    assert row["group"] == ("new" if ack else "old")
    writer = "Seastar" if seastar else "Native"
    reopen = "Seastar" if row["reopen_seastar"] else "Native"
    cut_rows.append(f'| {n} | {writer} | {reopen} | {row["acked"]} | {row["unresolved"]} | {row["group"]} |')
assert "\n".join(cut_rows) in doc
