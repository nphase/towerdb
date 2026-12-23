# SPDX-License-Identifier: BUSL-1.1
"""Require matched images, effective grouping, unchanged durability and complete recovery."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
from unittest.mock import Mock, patch

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reclaim_reads_report import cleaning_plan, compare, control_trigger, idle, turnover_timing, validate, verify
from capacity_plan import trigger
from cycle_ledger import shard
from stream_check import fields
from live_schedule import Versions
import settle_cleaning
import quiet_pass_report

data = root/"docs/results/reclaim-reads"
idle(data/"idle.jsonl")
idle(data/"idle-drain.jsonl", paced=True, paired_reads=True, idle_ms=100)
idle(data/"idle-drain-control.jsonl", paced=True)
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

settled = compare(data/"quiet-pilot", "PA", settled=True)
assert [r["seconds"] for r in settled] == [3, 3]
assert [r["settlement"]["later_commits"] for r in settled] == [1851, 1219]
assert [r["settlement"]["later_bytes"] for r in settled] == [90746880, 60399616]
assert all(r["settlement"]["new_pages"] == 4137 and r["expired"] == 87 for r in settled)
reject(lambda: compare(data/"quiet-pilot", "PA"))
reject(lambda: compare(data/"page-pilot", "APPA", settled=True))

arm = data/"quiet-pilot/1-P"
row = json.loads((arm/"verified.json").read_text())
stream = verify(arm/"stream.txt", deadlines=True)
# Use the saved last-reply sample as an unsettled observation. Keep
# the later target counters as upper bounds on submitted pages.
snapshot = deepcopy(row)
owners = snapshot["at_stop"] = snapshot.pop("settlement")["stop"]
for k in ("keys", "commit_generations", "pages_written"):
    snapshot["before"][k] = sum(o[k] for o in owners)
for o, c in zip(owners, snapshot["cleaner"]):
    c["commits"] = o["ring_async_commits"]
stop = settle_cleaning.verify_stop(snapshot, settled[0]["bounds"])
assert stop["pending"] and stop["relocated"] < stop["retired"]
assert stop["excess_pages"] == sum(max(0, o["ring_data_pages"] - settled[0]["bounds"]["trigger_pages"] + 1)
                                   for o in owners)
for key in ("ring_data_pages", "ring_async_commits", "ring_cleanup_pending", "ring_retired_pages",
            "ring_relocated_pages", "keys", "pages_written", "commit_generations"):
    broken = deepcopy(snapshot)
    broken["at_stop"][0][key] = 10**15
    reject(lambda: settle_cleaning.verify_stop(broken, settled[0]["bounds"]))
for path in (("initial", 0, "ring_data_pages"), ("initial", 1, "commit_generations"),
             ("stop", 0, "pages_written"), ("stop_bytes", 0), ("stop_ns",),
             ("verified", 0, "ring_wraps"), ("verified_ns",), ("sample_ns",)):
    broken = deepcopy(row)
    field = broken["settlement"]
    for part in path[:-1]:
        field = field[part]
    field[path[-1]] = 0 if path[-1] == "verified_ns" else 10**15
    reject(lambda: validate(broken, stream, False, paced=True, settled=True))
for key in ("ring_cleanup_pending", "keys", "publishing", "inflight", "ring_data_pages",
            "ring_retired_pages", "ring_relocated_pages", "ring_wraps", "ring_async_commits",
            "commit_generations", "pages_written"):
    broken = deepcopy(row)
    for stage in ("quiet", "verified"):
        broken["settlement"][stage][0][key] += 1
    reject(lambda: validate(broken, stream, False, paced=True, settled=True))
reject(lambda: validate(dict(row, recovery_bytes=[4096]*4), stream, False, paced=True, settled=True))


def fake_info(owners):
    return {f"reactor_{i}_{k}": value for i, owner in enumerate(owners) for k, value in owner.items()}


# A timer wait, outstanding expiry or progress during confirmation must
# invalidate a candidate even when one snapshot looks idle.
q = row["settlement"]
ready = fake_info(q["quiet"])
with patch.object(settle_cleaning, "time") as clock:
    clock.monotonic_ns.side_effect = range(0, 100 * 10**9, 10**9)
    responses = iter([dict(ready, reactor_0_ring_cleanup_pending=1),
                      dict(ready, reactor_1_keys=ready["reactor_1_keys"] + 1),
                      ready, dict(ready, reactor_2_pages_written=0), ready, ready])
    client = Mock()
    client.info.side_effect = responses
    _, proof = settle_cleaning.settle(client, lambda: {"bytes_written": q["stop_bytes"]},
                                       stream, q["initial"], fake_info(q["stop"]), 0)
    assert next(responses, None) is None and proof["verified"] == q["quiet"]
    assert clock.sleep.call_count == 6
    clock.monotonic_ns.side_effect = [1, 2, 600 * 10**9]
    reject(lambda: settle_cleaning.settle(client, lambda: {"bytes_written": q["stop_bytes"]},
                                           stream, q["initial"], fake_info(q["stop"]), 0))

    # The old deadline can expire during a single 250,000-key owner lap.
    million = dict(stream, live=dict(stream["live"], count=1000000))
    clock.monotonic_ns.side_effect = [1, 2, 601 * 10**9, 1800 * 10**9]
    client.info.reset_mock()
    client.info.side_effect = [dict(ready, reactor_0_ring_cleanup_pending=1)]
    reject(lambda: settle_cleaning.settle(client, lambda: {"bytes_written": q["stop_bytes"]},
                                           million, q["initial"], fake_info(q["stop"]), 0))
    client.info.assert_called_once_with()

turns = compare(data/"quiet-turnover", "APPA", settled=True)
assert all(r["seconds"] == r["missed"] == 60 and r["keys"] == 16000 and r["expired"] == 999
           and r["sets"] == 27000 and r["gets"] == 153000 for r in turns)
assert [r["turnover"]["late"] for r in turns] == [17112, 13187, 12879, 17251]
assert [r["settlement"]["later_commits"] for r in turns] == [143, 1226, 1287, 149]
assert [r["settlement"]["stale_pages"] for r in turns] == [4516, 4503, 4512, 4511]
for r in turns:
    post, pages = r["turnover"], r["settlement"]
    assert post["by_second"] == 51 and post["seconds"] == post["missed"] == 9
    assert post["scheduled"] == [5742, 5606, 5757, 5845] and post["gets"] == 22950
    assert pages["new_pages"] + pages["relocated"] + pages["descriptors"] == r["write_bytes"] // 4096
    assert pages["changed"] == 16000 and pages["repeated"] == 11000
    assert min(pages["wraps"]) >= 5 and pages["min_foreground_turns"] > 1.19
for p, a in ((1, 0), (2, 3)):
    assert .45 < 1 - turns[p]["write_bytes"] / turns[a]["write_bytes"] < .48
    assert turns[p]["p99_ms"] < turns[a]["p99_ms"]
    assert turns[p]["settlement"]["observed_ms"] > turns[a]["settlement"]["observed_ms"]
assert turns[1]["turnover"]["worst_p99_ns"] > turns[0]["turnover"]["worst_p99_ns"]
assert turns[2]["turnover"]["worst_p99_ns"] < turns[3]["turnover"]["worst_p99_ns"]

# One ring requires 5,505 complete SETs. Make it impossible to prove
# turnover at 51 seconds, even though enough SETs have been scheduled.
with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp)/"stream.txt"
    source = data/"quiet-turnover/1-A/stream.txt"
    plan = verify(source)["live"]
    lines = source.read_text().splitlines()
    for i, line in enumerate(lines):
        if line.startswith("WINDOW second=51 "):
            lines[i] = line.replace("backlog=2 ", "backlog=102 ")
    path.write_text("\n".join(lines) + "\n")
    adjusted = turnover_timing(path, plan, 16516, 3000)
    assert adjusted["by_second"] == 52 and adjusted["seconds"] == 8
    # The p99 bin spanning the deadline can include on-time samples.
    # With 2,550 GETs, 25 late replies pass while 26 fail.
    for n, missed in ((25, 0), (26, 1)):
        replacement = f"WINDOW second=60 gets=2550 sets=450 late={n} p99_ns=250111"
        path.write_text("\n".join(replacement if line.startswith("WINDOW second=60 ") else line
                                  for line in lines) + "\n")
        result = turnover_timing(path, plan, 16516, 3000)
        prior = next(line for line in lines if line.startswith("WINDOW second=60 "))
        old = int(prior.split("late=")[1].split()[0]) > 25
        assert result["missed"] == adjusted["missed"] - old + missed

large = compare(data/"quiet-minute", "PA", settled=True)
assert all(r["seconds"] == r["missed"] == 60 and r["keys"] == 200000 and r["expired"] == 1689
           and r["turnover"] is None and r["settlement"]["changed"] == 27000
           and r["settlement"]["repeated"] == 0 and r["settlement"]["wraps"] == [1]*4
           and r["settlement"]["later_fraction"] > .60 and r["blocked_fraction"] > .9999 for r in large)
assert [r["peak_backlog"] for r in large] == [26293, 43297]
assert [r["final_backlog"] for r in large] == [1, 43297]
assert [r["settlement"]["later_commits"] for r in large] == [41482, 41349]
assert [round(r["p99_ms"]) for r in large] == [8875, 17918]
assert 2269 < large[1]["effective_rate"] < 2270 and 19319 < large[1]["drain_ms"] < 19320
assert .022 < 1 - large[0]["write_bytes"] / large[1]["write_bytes"] < .024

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
# Reusing the same schedule must not share trial edits or a different arrival rate.
changed = cleaning_plan(stream["live"], routes, 3000)
changed["owners"][0]["sets"] = -1
assert cleaning_plan(stream["live"], routes, 3000) == projection
slow = cleaning_plan(stream["live"], routes, 1500)
assert any(o["earliest_ns"] for o in projection["owners"])
for old, new in zip(projection["owners"], slow["owners"], strict=True):
    if old["earliest_ns"] is not None:
        assert 2*old["earliest_ns"] <= new["earliest_ns"] <= 2*old["earliest_ns"] + 1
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

# Verify the second restart as well as the timed workload. A partial
# traversal must be distinguishable from either no work or a full pass.
cuts, laps = quiet_pass_report.trials(data)
assert "\n".join(quiet_pass_report.tables(cuts, laps)) in (root/"docs/quiet-pass.md").read_text()
assert sum(r["sets"] for r in cuts+laps) == 164700
assert sum(r["gets"] for r in cuts+laps) == 933300
assert sum(r["pass"]["checked"] for r in cuts+laps) == 496000
assert [r["pass"]["released"] for r in cuts] == [15, 18]
assert all(r["expired"] == 87 and r["seconds"] == 3 for r in cuts)
for r in laps:
    lap = r["pass"]
    wait = r["no_prior_wait"]
    assert 250000 < wait["p99_lower_ns"] <= wait["p99_upper_ns"] <= r["p99_ms"] * 1e6
    assert 0 < wait["late_lower"] <= wait["late_upper"] == r["late"]
    assert r["sets"] == 27000 and r["gets"] == 153000 and r["seconds"] == 60
    assert r["expired"] == {16000: 999, 200000: 1689}[r["keys"]]
    live = 3 * (r["keys"] - r["expired"])
    assert lap["pages"] - live == lap["released"] == r["settlement"]["stale_pages"]
    assert lap["written"] == 4096 * (live + lap["generations"])
    assert lap["total_ratio"] == (r["write_bytes"] + lap["written"]) / (8200 * r["sets"])

reject(lambda: compare(data/"lap-cut", "PA", settled=True))
reject(lambda: compare(data/"lap-cut", "PA", settled=True, post_cleanup="full"))
reject(lambda: compare(data/"quiet-pilot", "PA", settled=True, post_cleanup="cut"))
for directory, mode in (("lap-cut/1-P", "cut"), ("lap-turnover/2-P", "full")):
    arm = data/directory
    row = json.loads((arm/"verified.json").read_text())
    stream = verify(arm/"stream.txt", deadlines=True)
    for path in (("start", 0, "keys"), ("stop", 0, "ring_wraps"),
                 ("recovered", "digest"), ("recovery", "bytes_written", 3),
                 ("recovery", "bytes_read", 0), ("reopened", 1, "commit_generations"),
                 ("initial", "num_read_ops", 1), ("final", "bytes_written", 2),
                 ("mode",), ("queued_ns",), ("verified_ns",)):
        broken = deepcopy(row)
        proof = broken["pass"]
        field = proof
        for key in path[:-1]:
            field = field[key]
        if path[0] == "recovery" and path[1] == "bytes_written":
            field[path[-1]] = 4096
        else:
            field[path[-1]] = 5 if path[-1] == "ring_wraps" else 0
        assert proof != row["pass"], path
        if mode == "full":
            proof["verified"] = deepcopy(proof["stop"])
        reject(lambda: validate(broken, stream, False, paced=True, settled=True, post_cleanup=mode))
    if mode == "cut":
        # Owner 0 retired 36 pages before the cut and recovered four
        # generations. Its 33 observed relocations need four descriptors.
        broken = deepcopy(row)
        broken["pass"]["final"]["bytes_written"][0] = 36 * 4096
        reject(lambda: validate(broken, stream, False, paced=True, settled=True, post_cleanup=mode))
    else:
        broken = deepcopy(row)
        for stage in ("stop", "verified"):
            broken["pass"][stage][0]["ring_retired_pages"] -= 1
        reject(lambda: validate(broken, stream, False, paced=True, settled=True, post_cleanup=mode))
