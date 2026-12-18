# SPDX-License-Identifier: BUSL-1.1
"""Replay queue attribution, including overlapped storage target gaps."""
import gzip
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from live_stages import REQUEST, Waits, analyze, ordered, recording
from reclaim_reads_report import compare, resumption
from route_report import STAGES
from stream_check import fields, verify

data = root/"docs/results/reclaim-reads"


def reject(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("accepted corrupt stage data")


gets = [0, 3, 5, 6, 8, 21]
waiting = Waits(gets)
for due in range(24):
    waiting.advance(due)
    for a in range(due, 25):
        for b in range(a, 25):
            expected = sum(max(0, b-max(a, t)) for t in gets if t > due)
            assert waiting.through(b) - waiting.through(a) == expected
with recording(1, False) as disabled:
    assert disabled == (None, None)


def oversized():
    with recording(262145, True):
        pass


reject(oversized)
for name, seconds, count in (("pilot", 3, 16000), ("minute", 60, 200000)):
    folder = data/("stage-"+name)
    for arm in compare(folder, "PA"):
        path = folder/arm["trial"]
        row = json.loads((path/"stages.json").read_text())
        stream = verify(path/"stream.txt", deadlines=True, timing=True)
        assert arm["seconds"] == seconds and arm["keys"] == count
        assert row["commands"] == dict(GET=seconds*2550, SET=seconds*450)
        assert row["digest"] == stream["digest"] and 0 < row["target_gaps"] <= 262144
        assert row["duration_ns"] == seconds*10**9 + stream["deadlines"]["drain_ns"]
        assert 0 < row["target_gap_ns"] <= row["duration_ns"]
        assert row["blocked_ns"] == stream["timing"]["blocked_ns"] == row["groups"]["all"]["blocked_ns"]
        assert row["stages"].keys() == row["commands"].keys()
        assert sum(v["wait"] for group in row["stages"].values() for v in group.values()) == row["blocked_ns"]
        for op, group in row["stages"].items():
            assert set(group) == {"probe", *STAGES[1:]}
            for v in group.values():
                assert 0 <= v["wait_target"] <= v["wait"] and 0 <= v["target"] <= v["ns"]
                assert 0 <= 250000 * v["late"] <= v["ns"]
            sums = next(fields(s.split()[1:]) for s in (path/"stream.txt").read_text().splitlines()
                        if s.startswith(op+"_SUM "))
            assert sum(v["ns"] for k, v in group.items() if k != "pacing") == sums["rtt_ns"]
        assert row["stages"]["GET"]["pacing"]["ns"] == stream["timing"]["other_ns"]
        if name == "pilot":
            assert analyze(path) == row
        else:
            queue = [op["queue"] for op in row["stages"].values()]
            wait = sum(q["wait"] for q in queue)
            assert .539 < wait/row["blocked_ns"] < .542
            assert .80 < sum(q["wait_target"] for q in queue)/wait < .81

pilot = data/"maint-pilot"
m, i = compare(pilot, "MI")
assert m["resume"]["maintenance_gets"] == 11 and m["resume"]["maintenance_checks"] == 118
assert i["resume"]["maintenance_gets"] == i["resume"]["maintenance_checks"] == 0
row = json.loads((pilot/"1-M/verified.json").read_text())
reject(lambda: resumption(row, "I"))
row["resume"]["owners"][0]["ring_maintenance_gets"] = 10**9
reject(lambda: resumption(row, "M"))

trials = compare(data/"maint-minute", "IMMI")
assert all(t["seconds"] == t["missed"] == 60 and t["keys"] == 200000 and
           t["expired"] == 1689 and t["blocked_fraction"] > .998 for t in trials)
assert [t["p99_ms"] for t in trials] == [653.262847, 253.493247, 2730.491903, 1946.157055]
assert [t["resume"]["maintenance_gets"] for t in trials] == [0, 1011, 6464, 0]
assert [t["resume"]["maintenance_checks"] for t in trials] == [0, 6083, 20309, 0]
assert [t["resume"]["independent_gets"] for t in trials] == [421, 252, 2039, 2839]
delay = (data.parent/"docker-maintenance-delay.txt").read_text().splitlines()
assert len(delay) == 10
for i, line in enumerate(delay):
    owners = str(1 + i//5)
    if i % 5 == 4:
        assert line == f"RECOVERED {owners} 5"
        continue
    tag, count, runtime, policy, duration, checks = line.split()
    assert tag == "ORDER" and count == owners and runtime == ("seastar" if i in (2, 3) else "native")
    if i % 5 in (1, 2):
        assert policy == "maintenance" and int(duration) < 200000000 and int(checks) in (1, 2)
    else:
        assert policy == "queued" and int(duration) > 450000000 and checks == "0"

arm = data/"stage-pilot/1-P"
plan = verify(arm/"stream.txt", deadlines=True)["live"]
raw = gzip.decompress((arm/"requests.bin.gz").read_bytes())
reject(lambda: list(ordered(raw[:-1], plan)))
reject(lambda: list(ordered(raw[REQUEST.size:]+raw[-REQUEST.size:], plan)))
for field in (0, 1, 2, 3, 4):
    row = list(REQUEST.unpack_from(raw))
    row[field] = 1000000
    reject(lambda: list(ordered(REQUEST.pack(*row)+raw[REQUEST.size:], plan)))
