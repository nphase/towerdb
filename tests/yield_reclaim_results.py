# SPDX-License-Identifier: BUSL-1.1
"""Check bounded cleanup deferral, cold scans and independent reply-chain replay."""
from copy import deepcopy
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reclaim_reads_report import check_priority, idle
from reclaim_width_report import load, tables
from set_queue import Replay, queue_distribution, validate
from stream_check import verify


def rejects(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("invalid scheduling record accepted")


# One slow SET delays two GETs on its lane. A GET on another lane
# and a GET after the gap remain unchanged in every replay.
simulation = Replay()
simulation.observe(0, 0, 0, 100, True, 40, 50)
simulation.observe(1, 10, 10, 17, False, 2, 0)
simulation.observe(0, 20, 100, 110, False, 4, 0)
simulation.observe(0, 40, 110, 115, False, 1, 0)
simulation.observe(0, 120, 120, 130, False, 0, 0)
assert simulation.gets == dict(actual=[7, 90, 75, 10], half_set_queue=[7, 70, 55, 10],
                               set_queue=[7, 50, 35, 10], set_publication=[7, 40, 25, 10],
                               set_service=[7, 10, 5, 10], both_queues=[5, 46, 30, 10],
                               no_prior=[7, 10, 5, 10])
rejects(lambda: simulation.observe(0, 140, 141, 150, False, 0, 0))
rejects(lambda: simulation.observe(0, 140, 140, 150, True, 9, 2))
assert simulation.report()["actual"]["p99_ns"] == 90
assert queue_distribution([250000] + [0]*99) == dict(count=100, p50_ns=0, p99_ns=0,
                                                     max_ns=250000, late=1, total_ns=250000)

data = root/"docs/results"
doc = (root/"docs/yield-reclaim.md").read_text()
runs = idle(data/"docker-yield-idle.jsonl", paced=True, paired_reads=True)
assert all(row["yields"] == 0 for row in runs)
assert sum(row["verified"] for row in runs) == 4092
checked = sets = 0
for tag, order, mode in (("pilot", "NY", "cut"), ("joined", "YNNY", "full"), ("minute", "NYYN", "cut")):
    folder = data/"reclaim-reads"/f"yield-{tag}"
    rows = load(folder, order, mode)
    assert "\n".join(tables(rows)) in doc
    if tag == "joined":
        assert sum(r["yields"] for r in rows) == 4950
        assert sum(r["tail"]["queued"] for r in rows) == 11612
        assert sum(r["tail"]["slow_rtt"] for r in rows) == 96
        for key, title in zip((*Replay.cases, "no_prior"),
                              ("Measured", "Half SET queue", "No SET queue", "No SET publication",
                               "No SET service", "Neither owner queue", "No prior wait"), strict=True):
            slow, late = (sum(r["replay"][key][k] for r in rows) for k in ("slow", "late"))
            assert f"| {title} | {slow:,} | {late:,} |" in doc
    for label, row in zip(order, rows, strict=True):
        assert row["seconds"] == (3 if tag == "pilot" else 60)
        assert row["p99_ms"] >= .250 and row["trial_pct"] == 75
        assert (row["yields"] > 0) == (label == "Y")
        assert ("owner_queue" in row) == ("replay" in row) == (tag != "minute")
        if "owner_queue" in row:
            assert row["owner_ns"] + row["own_ns"] <= row["wait_ns"]
            assert 0 < row["barriers_ns"] <= row["background_ns"]
            assert row["background_ns"] + row["other_ns"] <= row["owner_ns"]
        if tag != "pilot":
            assert row["sets"] == 27000 and row["gets"] == 153000 and row["expired"] == 999
            assert row["settlement"]["repeated"] == 11000 and min(row["settlement"]["wraps"]) >= 1
            assert row["settlement"]["min_foreground_turns"] > 1
        checked += 2 * row["pass"]["checked"]
        sets += row["sets"]
assert checked == 320000 and sets == 218700

trial = data/"reclaim-reads/yield-pilot/2-Y"
stream = verify(trial/"stream.txt", deadlines=True, timing=True)
sample = json.loads((trial/"verified.json").read_text())
bounds = load(trial.parent, "NY", "cut")[1]["bounds"]
rejects(lambda: check_priority(sample, "N", bounds))
for field in ("commits", "joined", "expiry", "yields"):
    for n in (-1, 1000000, True):
        bad = deepcopy(sample)
        bad["priority"][field][0] = n
        rejects(lambda: check_priority(bad, "Y", bounds))
bad = deepcopy(sample)
bad["priority"]["enabled"] = False
rejects(lambda: check_priority(bad, "N", bounds))
trace = json.loads((trial.parent/"queue.jsonl").read_text().splitlines()[1])
for field in ("groups", "count", "p50_ns", "late", "actual", "set_queue", "no_prior", "both_queues"):
    bad = deepcopy(trace)
    if field == "groups":
        bad[field][0] -= 1
    elif field in bad["replay"]:
        bad["replay"][field]["p99_ns"] = bad["replay"]["actual"]["p99_ns"] + 10**9
    else:
        bad["owner_queue"]["writes"][field] = 10**12
    rejects(lambda: validate(bad, stream, sample))
