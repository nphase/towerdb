# SPDX-License-Identifier: BUSL-1.1
"""Replay live-capacity client timings, queue heads and owner overlaps."""
import gzip
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from live_stalls import ORIGIN, ROW, analyze, intervals, recording, summarize
from reclaim_reads_report import compare

data = root/"docs/results/reclaim-reads"


def reject(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("accepted corrupt live timing data")


# A later, nested command must not hide an earlier one. Two shorter
# overlaps do not establish that one command was slow for five ms.
ms = 10**6
match = intervals([(10*ms, 17*ms), (0, 20*ms), (20*ms, 26*ms)])
assert match(14*ms, 19*ms)
assert not match(14*ms, 19*ms-1)
assert not match(17*ms, 23*ms)
assert not intervals([(0, 2*ms)])(-10*ms, 10*ms)
with recording(4, 10**9, False) as disabled:
    assert disabled == (None, None)


def oversized():
    with recording(4, 262145, True):
        pass


reject(oversized)
pilot = data/"stall-pilot"
arms = compare(pilot, "PA")
assert all(r["seconds"] == 3 and r["keys"] == 16000 and r["expired"] == 87 for r in arms)
p, a = (analyze(pilot/mode) for mode in ("1-P", "2-A"))
assert p["groups"]["all"] == dict(heads=68, reads=938, blocked_ns=42732847391, head_ns=3645484728)
assert a["groups"]["all"] == dict(heads=149, reads=159, blocked_ns=314456955, head_ns=304195576)
assert p["first"][0]["slot"] == 0 and p["first"][0]["owner"] == 1
assert p["largest"][0]["slot"] == 5205 and p["largest"][0]["head_ns"] == 45043
assert p["slow"]["SET"]["total"] == 224 and a["groups"]["io"]["heads"] == 0

arm = pilot/"1-P"
raw = gzip.decompress((arm/"client.bin.gz").read_bytes())
watch = json.loads(gzip.decompress((arm/"owners.json.gz").read_bytes()))
stream = arm/"stream.txt"
reject(lambda: summarize(stream, raw[:-1], watch))
reject(lambda: summarize(stream, raw, dict(watch, origin=watch["origin"]+1)))
reject(lambda: summarize(stream, raw, dict(watch, digest="bad")))
reject(lambda: summarize(stream, raw, dict(watch, records=watch["records"][1:])))
reject(lambda: summarize(stream, raw, dict(watch, series=[])))


def change(slot, field, delta):
    corrupted = bytearray(raw)
    offset = ORIGIN.size + slot * ROW.size
    row = list(ROW.unpack_from(raw, offset))
    row[field] += delta
    ROW.pack_into(corrupted, offset, *row)
    reject(lambda: summarize(stream, corrupted, watch))


change(0, 1, 1)  # SET summary and next blocked GET
change(0, 3, 10**8)  # gap outside the exchange
change(20, 0, -10**6)  # client passed an earlier outstanding reply
change(1, 1, 1)  # window or GET summary

minute = data/"stall-minute"
arms = compare(minute, "PA")
assert all(r["seconds"] == r["missed"] == 60 and r["keys"] == 200000 and r["expired"] == 1689 for r in arms)
assert [r["late"] for r in arms] == [92809, 124253]
assert [r["p99_ms"] for r in arms] == [98.172927, 8.863743]
p, a = (analyze(minute/mode) for mode in ("1-P", "2-A"))
assert p["groups"]["all"] == dict(heads=503, reads=3960, blocked_ns=369462376849, head_ns=25518251318)
assert a["groups"]["all"] == dict(heads=6487, reads=8224, blocked_ns=58903786211, head_ns=25890588954)
assert [r["groups"]["sets"]["heads"] for r in (p, a)] == [382, 6288]
assert [r["groups"]["io"]["heads"] for r in (p, a)] == [204, 275]
assert [r["groups"]["frequent_tight_client"]["heads"] for r in (p, a)] == [79, 183]
assert [r["first"][0]["slot"] for r in (p, a)] == [3702, 0]
assert [r["largest"][0]["slot"] for r in (p, a)] == [82414, 137639]
assert [r["largest"][0]["later"]["slow_set"] for r in (p, a)] == [17, 6]
assert [r["largest"][0]["later"]["slow_get"] for r in (p, a)] == [13, 6]
assert [r["slow"]["SET"]["total"] for r in (p, a)] == [1192, 12536]
assert [r["slow"]["GET"]["total"] for r in (p, a)] == [548, 530]
