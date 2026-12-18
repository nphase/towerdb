# SPDX-License-Identifier: BUSL-1.1
"""Require matched images, effective grouping, unchanged durability and complete recovery."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reclaim_reads_report import cleaning_plan, compare, control_trigger, idle, validate, verify
from capacity_plan import trigger
from cycle_ledger import shard
from stream_check import fields
from live_schedule import Versions

data = root/"docs/results/reclaim-reads"
idle(data/"idle.jsonl")
pilot = compare(data/"pilot", "BA")
assert all(row["keys"] == 16000 and row["seconds"] == 3 and row["sets"] == 1350
           and row["gets"] == 7650 and row["expired"] == 87 for row in pilot)
assert pilot[0]["final_backlog"] == 374 and pilot[0]["drain_ms"] == 205.262502
assert 2807 < pilot[0]["effective_rate"] < 2809
assert 4.81 < pilot[0]["controller_write_ratio"] < 4.82
assert pilot[0]["dispatch_p99_ms"] == 207.880191 and pilot[0]["rtt_p99_ms"] == 20.774911
assert 0.999 < pilot[0]["blocked_fraction"] < 1


million = compare(data/"million", "BA")
for row in million:
    assert row["keys"] == 1000000 and row["seconds"] == row["missed"] == 60
    assert row["gets"] == 153000 and row["sets"] == 27000 and row["expired"] == 1689
    assert row["blocked_fraction"] > .9999 and row["final_backlog"] > 0
    assert row["bounds"]["trigger_pages"] == 753283 and row["bounds"]["no_cleanup_pct"] == 78
    assert [o["sets"] for o in row["bounds"]["owners"]] == [6728, 6676, 6791, 6805]
    assert [o["earliest_ns"] < 8 * 10**9 for o in row["bounds"]["owners"]] == [False]*3 + [True]
assert million[0]["reads_saved"] == 3 * million[0]["reads"] == 48171
assert [r["final_backlog"] for r in million] == [50108, 19615]


def reject(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("accepted corrupt read comparison")


idle(data/"page-idle.jsonl", paced=True)
short = compare(data/"page-pilot", "APPA")
assert all(r["keys"] == 16000 and r["seconds"] == r["missed"] == 3 and r["expired"] == 87
           and r["gets"] == 7650 and r["sets"] == 1350 for r in short)
assert [r["commits"] for r in short] == [2278, 846, 849, 2278]
assert short[1]["pacing"] == dict(growth=485, timer=354, pressure=0)
assert short[2]["pacing"] == dict(growth=491, timer=351, pressure=0)
arm = data/"page-pilot/2-P"
sample = json.loads((arm/"verified.json").read_text())
stream = verify(arm/"stream.txt", deadlines=True)
reject(lambda: validate(sample, stream, False))
reject(lambda: validate(dict(sample, paced=False), stream, False, paced=True))
reject(lambda: validate(dict(sample, pacing=[]), stream, False, paced=True))
for n in (-1, 0.5, 100000):
    bad = deepcopy(sample)
    bad["pacing"][0]["growth"] = n
    reject(lambda: validate(bad, stream, False, paced=True))

paced_minute = compare(data/"page-minute", "PAAP")
assert all(r["keys"] == 200000 and r["seconds"] == r["missed"] == 60 and r["expired"] == 1689
           and r["gets"] == 153000 and r["sets"] == 27000 for r in paced_minute)
assert [r["final_backlog"] for r in paced_minute] == [0, 2, 4, 0]
assert [r["peak_unfinished_lower_bound"] for r in paced_minute] == [308, 738, 950, 113]
assert [round(r["p99_ms"], 3) for r in paced_minute] == [5.038, 85.197, 200.540, 8.897]
for p, a in ((0, 1), (3, 2)):
    paced, default = paced_minute[p], paced_minute[a]
    assert .48 < 1 - paced["write_bytes"] / default["write_bytes"] < .50
    assert paced["pacing"]["pressure"] == 0 and paced["pacing"]["growth"] > paced["pacing"]["timer"] > 0
    assert paced["late"] < default["late"] and paced["set_p99_ms"] < default["set_p99_ms"]

# Only the first two arms of the interrupted run reached recovery.
partial = data/"interrupted"
first, second = compare(partial, "CB")
assert first["peak_backlog"] == 4 and first["peak_unfinished_lower_bound"] == 63
assert first["waiting_arrival_second"] == 41 and 3.0632 < first["mean_unfinished"] < 3.0633
assert first["trial_pct"] == 86 and second["final_backlog"] == 8823
failed = partial/"3-A"
reject(lambda: verify(failed/"stream.txt", deadlines=True))
assert not (failed/"verified.json").exists()
rows = (failed/"stream.txt").read_text().splitlines()
assert len(rows) == 53 and rows[0] == (partial/"1-C/stream.txt").read_text().splitlines()[0]
last = fields(rows[-1].split()[1:])
assert last["second"] == 51 and last["backlog"] == 40986
phase, sample = map(json.loads, (failed/"failure.jsonl").read_text().splitlines())
assert phase["phase"] == "run" and not sample["storage_refusals"]
assert (failed/"error.txt").read_text().strip().endswith("lane=8 seq=7960 SET TCP receive timeout")
slot = 7960 * 20 + 7
key = 99999858827
assert Versions(200000, 180000).version(key - 99999800000) == slot + 1
assert shard(key.to_bytes(8, "little"), 4) == 3 and sample["reactor_3_inflight"] == 2

minute = compare(data/"minute", "CBAABC")
assert [r["trial_pct"] for r in minute] == [86, 75, 75, 75, 75, 86]
assert all(r["keys"] == 200000 and r["seconds"] == r["missed"] == 60 and r["expired"] == 1689
           and r["sets"] == 27000 and r["gets"] == 153000 for r in minute)
assert all(r["bounds"]["no_cleanup_pct"] == 86 for r in minute)
assert [r["final_backlog"] for r in minute] == [0, 630, 2, 46029, 27034, 0]
assert [r["peak_unfinished_lower_bound"] for r in minute] == [35, 11107, 8560, 48304, 27034, 1821]
assert minute[0]["peak_backlog"] == 4 and minute[0]["waiting_arrival_second"] == 24
assert minute[1]["p99_ms"] > minute[2]["p99_ms"] and minute[3]["p99_ms"] > minute[4]["p99_ms"]

controls = compare(data/"control", "ABCCBA")
assert [r["trial_pct"] for r in controls] == [75, 75, 81, 81, 75, 75]
assert all(r["keys"] == 16000 and r["seconds"] == r["missed"] == 3 and r["expired"] == 87
           for r in controls)
assert all((r["reads"] == r["commits"] == 0) == (r["trial_pct"] == 81) for r in controls)
case = data/"control/3-C"
clean = json.loads((case/"verified.json").read_text())
stream = verify(case/"stream.txt", deadlines=True)
reject(lambda: validate(clean, stream, False))  # Control cannot count as a separate-read trial.
reject(lambda: validate(dict(clean, trial_pct=80), stream, False, control=True))
dirty = deepcopy(clean)
dirty["cleaner"][0]["reads"] = 1
reject(lambda: validate(dirty, stream, False, control=True))

arm = data/"pilot/1-B"
base = json.loads((arm/"verified.json").read_text())
stream = verify(arm/"stream.txt", deadlines=True)
# Check the forward projection against the reverse version lookup. In
# this pilot all 1,350 writes visit different IDs. Count every TTL as a
# separate tombstone even though real expiry can combine them.
routes = base["load"]["routing"]
projection = pilot[0]["bounds"]
assert projection["no_cleanup_pct"] == 81 and projection == pilot[1]["bounds"]
assert control_trigger(stream["live"], routes, 3000) == 81
reject(lambda: control_trigger(dict(stream["live"], commands=20), routes, 20))
reject(lambda: control_trigger(dict(stream["live"], commands=604800 * 10_000_000), routes, 10_000_000))
writes = [[] for _ in range(4)]
schedule = Versions(16000, 9000)
for i in range(16000):
    version = schedule.version(i)
    if version:
        key = (stream["live"]["first"] + i).to_bytes(8, "little")
        writes[shard(key, 4)].append(version - 1)
for n, slots, owner in zip(routes["observed_keys"], writes, projection["owners"]):
    pages, first, ttls = 3*n, None, 0
    for slot in sorted(slots):
        ttl = (slot // 20) % 16 == 0
        pages += 3 + ttl
        ttls += ttl
        if first is None and pages >= projection["trigger_pages"]:
            first = slot * 10**9 // 3000
    assert owner == dict(sets=len(slots), ttls=ttls, max_pages=pages, earliest_ns=first)
    assert pages < trigger(routes["pages_per_shard"], 81)
assert any(o["max_pages"] >= trigger(routes["pages_per_shard"], 80) for o in projection["owners"])
control = cleaning_plan(stream["live"], dict(routes, ring_start_pct=81), 3000)
assert all(o["earliest_ns"] is None for o in control["owners"])
longer = cleaning_plan(dict(stream["live"], commands=180000), routes, 3000)
assert longer["no_cleanup_pct"] is None and sum(o["sets"] for o in longer["owners"]) == 27000

for path in (("combined",), ("before", "storage_refusals"), ("before", "checkpoints"),
             ("cleaner", 1, "reads_saved"), ("cleaner", 2, "commits"), ("final", "bytes_written", 0),
             ("initial", "num_read_ops", 3), ("final", "num_read_ops", 0), ("load", "reused"),
             ("load", "msetnx_by_owner", 0), ("recovered", "expired"), ("recovered", "digest")):
    row = deepcopy(base)
    node = row
    for part in path[:-1]:
        node = node[part]
    node[path[-1]] = 10**12
    reject(lambda: validate(row, stream, True))

with tempfile.TemporaryDirectory() as tmp:
    folder = Path(tmp)
    for name in ("1-B", "2-A"):
        (folder/name).mkdir()
        for file in ("verified.json", "stream.txt"):
            (folder/name/file).write_bytes((data/"pilot"/name/file).read_bytes())
    altered = folder/"2-A/verified.json"
    variant = json.loads(altered.read_text())
    variant["hashes"][0] = "0"*64
    altered.write_text(json.dumps(variant))
    reject(lambda: compare(folder, "BA"))
