# SPDX-License-Identifier: BUSL-1.1
"""Reconcile continuous reads, confirmed publication and post-restart state."""
from copy import deepcopy
import json
from pathlib import Path
import shutil
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
import client_placement
import read_backlog_report
from read_interval_report import compare, latency, missed_seconds, prior_wait_ranges, summarize, tables, tail_bounds
from live_schedule import Versions
from stream_check import check_waits, verify

records = root / "docs/results/reclaim-reads/continuous"
report = (root/"docs/read-interval.md").read_text()


# Native and Seastar both leave an empty drain unthrottled. During
# foreground reads, staged data can satisfy a GET without device I/O.
idle = [json.loads(line) for line in (records.parent/"read-duty.jsonl").read_text().splitlines()]
assert len(idle) == 8
for i, result in enumerate(idle):
    assert result["runtime"] == ("native" if i < 4 else "seastar")
    assert result["combined"] == bool(i & 2)
    assert result["read_duty_pct"] == 50 and result["idle_ms"] == 100
    assert result["pages"] == 6542 and result["writes"] == 257 and result["verified"] == 1023
    assert result["commits"] == 256 and result["timer"] == 255 and not result["growth"] + result["pressure"]
    assert result["reads"] == (256 if i & 2 else 1023)
    assert result["gets"] == result["inline"] + result["async_gets"]
    assert result["target_reads"] == result["reads"] + result["async_gets"]
    assert result["target_bytes"] == (1023 + result["async_gets"]) * 3 * 4096
    assert bool(result["gets"]) == bool(result["pauses"]) == bool(i & 1)
    assert result["pauses"] <= min(result["gets"], 255)
    assert result["pauses"] <= result["pause_ns"] <= result["pauses"] * 10000000
assert sum(t["gets"] for t in idle) == 10748 and sum(t["inline"] for t in idle) == 7


def checked(series, order, n, rate):
    half, gap = (6, 4) if n == 16000 else (60, 30)
    rows = compare(records/series, order)
    for t, mode in zip(rows, order, strict=True):
        r = t["read_interval"]
        receipt = json.loads((records/series/t["trial"]/"verified.json").read_text())
        first, reads, resumed = r["phases"]
        assert t["keys"] == n and t["seconds"] == 2*half+gap
        assert t["trial_pct"] == (75 if mode in ("A", "D") else 76)
        assert (mode in ("D", "E")) == ("pacing" in t)
        assert first["sets"] == resumed["sets"] == 3*rate*half//20
        assert first["gets"] == resumed["gets"] == 17*rate*half//20
        assert reads["gets"] == rate*gap and reads["sets"] == 0
        assert t["gets"] == sum(s["gets"] for s in r["phases"])
        assert t["sets"] == sum(s["sets"] for s in r["phases"])
        assert t["late"] == sum(s["late"] for s in r["phases"])
        delay = r["delay"]
        assert t["late"] == sum(delay[k] for k in ("rtt_only", "dispatch_only", "both", "combined"))
        if rate == 3000:
            assert delay["after_get"] == delay["after_set"] == delay["blocked"] == 0
        assert t["missed"] == sum(s["deadlines"]["missed_seconds"] for s in r["phases"])
        assert r["written"] + r["resumed"] == t["write_bytes"]
        assert r["matched"]["gets"] == len(r["indices"])*rate
        assert r["read_commits"] >= r["matched"]["lower_bound"]
        assert r["quiet"]["gets"] == len(r["quiet_indices"])*rate
        assert not set(r["quiet_indices"]).intersection(r["indices"])
        assert r["matched"]["late"] + r["quiet"]["late"] <= reads["late"]
        assert r["quiet"]["lower_bound"] == 0
        assert r["resumed_ratio"] == (t["write_bytes"] - r["written"])/(8200 * resumed["sets"])
        assert r["copy_ratio"] == (t["settlement"]["relocated"] - r["copied"])*4096/(8200 * resumed["sets"])
        assert 0 < r["first_stable_ns"] < r["confirmed_ns"] < gap*10**9
        live = receipt["recovered"]["live"]
        assert live["commands"] == 2*half*rate and live["rate"] == rate and live["read_seconds"] == gap
        assert receipt["recovered"]["checked"] == n and not any(receipt["recovery_bytes"])
        assert t["expired"] == Versions(n, 2*half*rate).coverage(100)["expired"]
    for table in "\n".join(tables(rows)).split("\n\n"):
        assert table in report, "read interval report differs from retained data"
    return rows


assert latency(summarize([])) == "— | —"
# At the pass boundary two late GETs out of 200 still meet p99.
windows = [dict(gets=200, late=2, p99_ns=249999, max_ns=350000, blocked_ns=0),
           dict(gets=200, late=4, p99_ns=260000, max_ns=350000, blocked_ns=0),
           dict(gets=200, late=5, p99_ns=270000, max_ns=350000, blocked_ns=500000)]
assert [w["no_wait"] for w in missed_seconds(windows, 2)] == [4, 3]
assert [w["no_wait"] for w in missed_seconds(windows, 7)] == [4, 0]
pilot = checked("pilot", "HE", 16000, 3000)
assert all(t["read_interval"]["quiet_indices"] == [3] for t in pilot)
assert [t["read_interval"]["read_commits"] for t in pilot] == [4, 1884]
assert all(t["missed"] == 0 and t["read_interval"]["indices"] == [1] for t in pilot)


def million(series, order, rate, late, missed):
    rows = checked(series, order, 1_000_000, rate)
    assert sum(t["late"] for t in rows) == late
    assert [t["missed"] for t in rows] == missed
    for ordinary, paced in (rows[:2], rows[:1:-1]):
        assert "pacing" not in ordinary and "pacing" in paced
        control, experiment = ordinary["read_interval"], paced["read_interval"]
        assert control["indices"] == experiment["indices"] and experiment["indices"]
        assert experiment["read_commits"] > control["read_commits"]
        assert experiment["quiet_indices"] == control["quiet_indices"]
    return rows


early = million("early", "ADDA", 3000, 448, [1, 0, 0, 0])
assert early[0]["read_interval"]["phases"][1]["deadlines"]["worst_second"] == 17
failure, = early[0]["read_interval"]["failures"]
assert (failure["second"], failure["allowance"], failure["no_wait"]) == (77, 30, 78)
for control, paced in (early[:2], early[:1:-1]):
    a, d = control["read_interval"], paced["read_interval"]
    assert d["indices"] == list(range(1, 15))
    assert d["quiet_indices"] == list(range(16, 30))
    assert d["matched"]["median_ns"] - a["matched"]["median_ns"] > 22000
    assert abs(d["quiet"]["median_ns"] - a["quiet"]["median_ns"]) < 8000
    assert a["matched"]["missed"] == d["matched"]["missed"] == 0
    assert abs(d["stale"] - a["stale"]) <= 3
    assert .330 <= d["resumed"]/a["resumed"] <= .331
    assert .312 <= paced["write_bytes"]/control["write_bytes"] <= .315
    assert [v["p99_ns"] < w["p99_ns"] for v, w in zip(d["phases"], a["phases"], strict=True)] == [True, False, True]


later = million("later", "HEEH", 3000, 399, [0]*4)
for control, paced in (later[:2], later[:1:-1]):
    h, e = control["read_interval"], paced["read_interval"]
    assert e["indices"] == list(range(1, 7)) and e["quiet_indices"] == list(range(8, 30))
    assert h["stale"] == e["stale"] == 58368
    assert abs(paced["settlement"]["stale_pages"] - control["settlement"]["stale_pages"]) == 3
    assert .699 <= e["resumed"]/h["resumed"] <= .700
    assert .744 <= paced["write_bytes"]/control["write_bytes"] <= .745
    assert [v["p99_ns"] < w["p99_ns"] for v, w in zip(e["phases"], h["phases"], strict=True)] == [True, False, True]
    assert 22000 < e["matched"]["median_ns"] - h["matched"]["median_ns"] < 31000
    assert e["quiet"]["median_ns"] < h["quiet"]["median_ns"]

slow = early + later
assert sum(t["gets"] for t in slow) == 3168000 and sum(t["sets"] for t in slow) == 432000
assert sum(t["read_interval"]["delay"]["rtt_only"] for t in slow) == 378 + 317
assert not any(t["peak_backlog"] for t in slow)


fast = million("fast", "HEEH", 16000, 5718, [1, 2, 2, 3])
assert sum(t["gets"] for t in fast) == 8448000 and sum(t["sets"] for t in fast) == 1152000
assert all(t["expired"] == 18000 and not t["turnover"] for t in fast)
assert [round(t["p99_ms"]*1000, 1) for t in fast] == [155.4, 126.5, 143.1, 148.0]
for control, paced in (fast[:2], fast[:1:-1]):
    h, e = control["read_interval"], paced["read_interval"]
    assert e["indices"] == list(range(1, 13)) and e["quiet_indices"] == list(range(14, 30))
    assert h["matched"]["missed"] == e["matched"]["missed"] == 0
    assert h["stale"] == e["stale"]
    assert abs(paced["settlement"]["stale_pages"] - control["settlement"]["stale_pages"]) <= 2
    assert .3948 < e["resumed"]/h["resumed"] < .395
    assert .397 < paced["write_bytes"]/control["write_bytes"] < .398
    assert [v["p99_ns"] < w["p99_ns"] for v, w in zip(e["phases"], h["phases"], strict=True)] == [True, False, True]

intervals = [t["read_interval"] for t in fast]
assert sum(r["delay"]["after_get"] + r["delay"]["after_set"] for r in intervals) == 60
assert sum(r["delay"]["blocked"] for r in intervals) == 38
assert sum(r["phases"][1]["deadlines"]["missed_seconds"] for r in intervals) == 1
assert [[w["second"] for w in r["failures"]] for r in intervals] == [[122], [53, 137], [122, 123], [22, 88, 109]]
assert all(w["no_wait"] > w["allowance"] for r in intervals for w in r["failures"])
assert intervals[0]["failures"][0]["no_wait"] == 377
assert max(p["max_ns"] for r in intervals for p in r["phases"]) == 1307114


duty_records = records.parent / "read-duty"
duty_report = (root/"docs/read-duty.md").read_text()


def drain_checked(series, order, n, late, missed):
    rows = compare(duty_records/series, order)
    assert [t["missed"] for t in rows] == missed and sum(t["late"] for t in rows) == late
    for t, mode in zip(rows, order, strict=True):
        r = t["read_interval"]
        duty = r["duty"]
        assert t["keys"] == n and t["trial_pct"] == 76 and "pacing" in t
        assert duty["pct"] == (50 if mode == "J" else 0)
        assert bool(duty["periods"][1]["count"]) == (mode == "J")
        assert r["both"]["lower_bound"] >= r["both"]["windows"] > 0
        assert not set(r["both"]["indices"]) & set(r["extra"]["indices"])
        assert r["both"]["windows"] + r["extra"]["windows"] <= r["matched"]["windows"]
        if mode == "E":
            assert not r["extra"]["lower_bound"]
        else:
            assert r["extra"]["lower_bound"] >= r["extra"]["windows"]
        assert not t["turnover"]
    for table in "\n".join(tables(rows)).split("\n\n"):
        if not table.startswith("| Run | Second |"):
            assert table in duty_report
    return rows


pilot_duty = drain_checked("pilot", "EJ", 16000, 4083, [16, 15])
assert pilot_duty[1]["read_interval"]["duty"]["periods"][1]["count"] == 389
assert all(t["expired"] == 339 and t["write_bytes"] == 428642304 for t in pilot_duty)


def reject(run):
    try:
        run()
    except ValueError:
        return
    raise AssertionError("inconsistent read interval accepted")


# A histogram bin straddling 250 µs cannot prove an RTT miss. Two
# windows each need three of the same four waits to become timely.
boundary = dict(allowance=2, late=5, no_wait=1, gets=200, p99_ns=300031, max_ns=320000,
                dispatch_p99_ns=50047, rtt_p99_ns=250111, blocked_ns=40000, other_ns=200000)
credit = dict(blocked=4, blocked_ns=80000, rtt_only=6, dispatch_only=0, both=0)
assert tail_bounds([boundary]*2, credit) == dict(rtt=0, dispatch=0, still_missed=1, waits=0)
over = dict(boundary, rtt_p99_ns=250367)
assert tail_bounds([over]*2, credit)["still_missed"] == 2
assert tail_bounds([dict(boundary, no_wait=3)], credit)["still_missed"] == 1
# Three GETs spent at least the bin floor near 12 ms before dispatch.
# Give them just enough other dispatch time to excuse one of them.
floor = 12000000 >> 14 << 14
burst = dict(boundary, p99_ns=13008895, max_ns=14000000, dispatch_p99_ns=floor+16383,
             blocked_ns=36000000, other_ns=floor-9999999)
credit = dict(blocked=3, blocked_ns=36000000, rtt_only=0, dispatch_only=3, both=0)
assert tail_bounds([burst], credit)["waits"] == 2
assert tail_bounds([dict(burst, other_ns=burst["other_ns"]-1)], credit)["waits"] == 3
reject(lambda: tail_bounds([burst], dict(credit, blocked=1)))
reject(lambda: tail_bounds([burst], dict(credit, dispatch_only=2)))
reject(lambda: tail_bounds([dict(burst, blocked_ns=19999999)], credit))
assert sum(i["tail_bounds"]["rtt"] for i in intervals) == 7
assert sum(i["tail_bounds"]["still_missed"] for i in intervals) == 8


# The final restart scan can pass even when a mid-run comparison fails.
# Keep the strict report closed to incomplete pairs. The diagnostic
# may present phase latency but must never split their controller bytes.
failed = duty_records/"fast"
try:
    compare(failed, "EJJE")
except ValueError as error:
    assert str(error) == "cleanup still pending before resumption"
else:
    raise AssertionError("unfinished cleanup admitted to comparison")

trials = read_backlog_report.inspect(failed, "EJJE")
for t in trials:
    r = t["read_interval"]
    assert t["keys"] == 1_000_000 and t["expired"] == 18_000 and t["seconds"] == 150
    assert (t["gets"], t["sets"]) == (2_112_000, 288_000) and not t["turnover"]
    assert [q["sets"] for q in r["phases"]] == [144000, 0, 144000]
    assert [q["gets"] for q in r["phases"]] == [816000, 480000, 816000]
    assert bool(r["pending"]) == (r["confirmed_ns"] is None)
    assert "written" not in r and "resumed" not in r
    assert t["prefix"]["full_spans"] == 0
for table in "\n".join(read_backlog_report.tables(trials)).split("\n\n"):
    assert table in duty_report
assert sum(t["late"] for t in trials) == 423405 and sum(t["missed"] for t in trials) == 592
assert sum(t["read_interval"]["tail_bounds"]["rtt"] for t in trials) == 466
assert sum(t["read_interval"]["tail_bounds"]["still_missed"] for t in trials) == 563
assert trials[0]["read_interval"]["tail_bounds"] == dict(rtt=96, dispatch=1, still_missed=134, waits=21)
assert trials[1]["read_interval"]["pending"] == [0] and trials[1]["read_interval"]["release"] == 740
assert trials[2]["read_interval"]["pending"] == [0] and trials[2]["read_interval"]["release"] == 4774
for control, spaced in (trials[:2], trials[:1:-1]):
    e, j = control["read_interval"], spaced["read_interval"]
    assert not e["pending"] and not e["release"]
    assert j["both"]["median_ns"] < e["both"]["median_ns"]
    assert j["phases"][2]["p99_ns"] > e["phases"][2]["p99_ns"]
    assert abs(spaced["write_bytes"]/control["write_bytes"] - 1) < .0001
    assert not j["quiet_indices"] and j["duty"]["periods"][1]["count"] > 130000
    assert 0 < e["both"]["windows"] == j["both"]["windows"]
    assert 0 < e["extra"]["windows"] == j["extra"]["windows"]
    assert e["extra"]["lower_bound"] == 0 and j["extra"]["lower_bound"] >= j["extra"]["windows"]
reject(lambda: read_backlog_report.inspect(duty_records/"pilot", "EJ"))

with tempfile.TemporaryDirectory() as tmp:
    pair = Path(tmp)/"pending"
    for name in ("1-E", "2-J"):
        shutil.copytree(failed/name, pair/name)
    path = pair/"2-J"/"verified.json"
    saved = json.loads(path.read_text())
    for mutation in ("controller", "pending", "recovery", "image", "time"):
        row = deepcopy(saved)
        sample = row["read_interval"]["samples"][-1]
        if mutation == "controller":
            row["read_interval"]["written"][0] = 0
        elif mutation == "pending":
            sample["owners"][0].update(publishing=0, ring_cleanup_pending=0)
        elif mutation == "recovery":
            row["recovered"]["checked"] -= 1
        elif mutation == "image":
            row["hashes"] = []
        else:
            sample["end_ns"] = row["read_interval"]["rpc_end_ns"]
        path.write_text(json.dumps(row))
        reject(lambda: read_backlog_report.inspect(pair, "EJ"))


# Recompute the two masks from guest topology. Keep CPU 11 unchanged.
layout = [[n, 0, n % 8] for n in range(16)]
assert client_placement.masks(layout) == {"E": [10, 11], "K": [11, 13]}
assert client_placement.masks(layout, prepare=True) == {"F": [11, 13, 15], "G": [11, 13, 15]}
reject(lambda: client_placement.masks([row for row in layout if row[2] != 7], prepare=True))
reject(lambda: client_placement.masks(layout + [layout[0]]))
reject(lambda: client_placement.masks([[n, 0, n] for n in range(16)]))
reject(lambda: client_placement.masks([r for r in layout if r[2] not in (5, 7)]))
reject(lambda: client_placement.verify(dict(topology=layout, owners=[2, 4, 6, 8],
                                            target=1, client=[10, 11]), "K"))

with tempfile.TemporaryDirectory() as tmp:
    folder = Path(tmp)/"duty"
    shutil.copytree(duty_records/"pilot", folder)
    path = folder/"2-J"/"verified.json"
    saved = json.loads(path.read_text())
    for change in ("pct", "too_long", "no_credit", "regression"):
        row = deepcopy(saved)
        end = row["end_pauses"]
        if change == "pct":
            end["pct"] = 0
        elif change == "too_long":
            end["owners"][0][1] = end["owners"][0][0]*10_000_000 + 1
        elif change == "no_credit":
            row["read_interval"]["settled_pauses"] = row["read_interval"]["begin_pauses"]
        else:
            end["owners"] = [[0, 0]]*4
        path.write_text(json.dumps(row))
        reject(lambda: compare(folder, "EJ"))


def placement_runs(series, long):
    rows = compare(duty_records/series, "EKKE")
    for t, name in zip(rows, "EKKE", strict=True):
        assert t["client_cpus"] == ([10, 11] if name == "E" else [11, 13])
        assert t["seconds"] == (70 if long else 16) and t["keys"] == 16000
        assert (t["gets"], t["sets"], t["expired"]) == ((976000, 144000, 999) if long else (42600, 5400, 339))
        assert t["trial_pct"] == 76 and "pacing" in t and "duty" not in t["read_interval"]
        assert t["prefix"]["full_spans"] == (6 if long else 0)
        assert t["prefix"]["minimum_acked"] == (35199 if long else 1330)
        turn = t["turnover"]
        if long:
            assert 3*(min(turn["scheduled"]) - turn["backlog"]) >= 16514
            assert turn["by_second"] == 10 and turn["gets"] == 840000
            assert turn["scheduled"] == [6016, 5845, 6022, 6117]
            assert turn["by_second"] + turn["seconds"] == t["seconds"]
            assert t["settlement"]["changed"] == 16000 and t["settlement"]["repeated"] == 128000
        else:
            assert not turn and t["write_bytes"] == 427696128
            assert t["read_interval"]["tail_bounds"]["rtt"] == 16
            assert t["read_interval"]["delay"]["after_set"] == t["read_interval"]["delay"]["after_get"] == 0
    for table in "\n".join(tables(rows)).split("\n\n"):
        if any(k in table for k in ["Client CPUs", "RTT alone", "Minimum SETs by deadline"]):
            assert table in duty_report
    return rows


short_runs = placement_runs("mask", False)
assert sum(t["late"] for t in short_runs) == 16146
span_runs = placement_runs("span", True)
assert sum(t["late"] for t in span_runs) == 176130
assert [t["missed"] for t in span_runs] == [70, 49, 64, 70]
assert [t["turnover"]["missed"] for t in span_runs] == [60, 40, 54, 60]
assert sum(t["read_interval"]["tail_bounds"]["rtt"] for t in span_runs) == 217
assert sum(t["read_interval"]["tail_bounds"]["still_missed"] for t in span_runs) == 247
for shared, separate in (span_runs[:2], span_runs[:1:-1]):
    assert shared["p99_ms"] > separate["p99_ms"] > separate["rtt_p99_ms"] > .25
    assert all(a["p99_ns"] > b["p99_ns"] for a, b in zip(shared["read_interval"]["phases"],
                                                        separate["read_interval"]["phases"], strict=True))

# Keep the global totals unchanged while corrupting individual owners.
with tempfile.TemporaryDirectory() as tmp:
    pair = Path(tmp)/"cpu"
    for name in ("1-E", "2-K"):
        shutil.copytree(duty_records/"span"/name, pair/name)
    path = pair/"1-E"/"verified.json"
    saved = json.loads(path.read_text())
    for mutation in ("client", "core", "turnover", "sets_in_window", "expired", "changed"):
        row = deepcopy(saved)
        if mutation == "client":
            row["placement"]["client"] = [11, 13]
        elif mutation == "core":
            row["placement"]["topology"][10][2] = 7
        elif mutation == "turnover":
            row["recovered"]["turnover"]["in_window"] = False
        else:
            values = row["recovered"]["owner_counts"][mutation]
            values[0] += 1
            values[1] -= 1
        path.write_text(json.dumps(row))
        reject(lambda: compare(pair, "EK"))


# CPU claims must account for all pollers and the payload worker.
with tempfile.TemporaryDirectory() as tmp:
    log = Path(tmp)/"stream.txt"
    original = (duty_records/"mask"/"1-E"/"stream.txt").read_text()
    pins = "PINNED reporter=15 poll0=11 poll1=13"
    header = "pin_workers=1 prepare_depth=16 "
    prepared = "PREPARED total=48000 deferred=92 overdue=17"
    fixture = header + original.replace("STREAM peak", pins+" producer=15\n"+prepared+"\nSTREAM peak", 1)
    log.write_text(fixture)
    row = verify(log)
    assert row["pinned_cpus"] == [11, 13, 15]
    assert row["preparation"] == dict(depth=16, total=48000, deferred=92, overdue=17)
    assert row["digest"] == verify(duty_records/"mask"/"1-E"/"stream.txt")["digest"]
    for before, after in [("poll1=13", "poll1=11"), ("producer=15", "producer=11"),
                          ("pin_workers=1 ", ""), (pins+" producer=15\n", ""),
                          ("prepare_depth=16 ", ""), ("overdue=17", "overdue=93"),
                          ("total=48000", "total=47999"), (prepared+"\n", "")]:
        assert before in fixture
        log.write_text(fixture.replace(before, after, 1))
        reject(lambda: verify(log))


# Only one second can account for a positive wait in the first case.
# In the next, the time that must fit in the second window requires at
# least three requests, even though both windows can hold all four by count.
bursts = [dict(late=9, blocked_ns=0, max_ns=320000), dict(late=7, blocked_ns=900000, max_ns=300000)]
assert prior_wait_ranges(bursts, dict(blocked=4, blocked_ns=900000)) == [(0, 0), (4, 4)]
bursts[0]["blocked_ns"] = 100000
assert prior_wait_ranges(bursts, dict(blocked=4, blocked_ns=900000)) == [(0, 1), (3, 4)]
assert prior_wait_ranges(bursts, dict(blocked=0, blocked_ns=0)) == [(0, 0), (0, 0)]
reject(lambda: prior_wait_ranges(bursts, dict(blocked=2, blocked_ns=900000)))
reject(lambda: prior_wait_ranges(bursts, dict(blocked=17, blocked_ns=900000)))
reject(lambda: prior_wait_ranges(bursts, dict(blocked=6, blocked_ns=1000001)))

payload_records = records.parent/"live-payloads"
payload_report = (root/"docs/live-payloads.md").read_text()


def payload_runs(series, order, keys, gets, sets, expired):
    rows = compare(payload_records/series, order)
    for t, mode in zip(rows, order, strict=True):
        assert t["client_cpus"] == [11, 13, 15]
        assert (t["keys"], t["gets"], t["sets"], t["expired"]) == (keys, gets, sets, expired)
        assert t["trial_pct"] == 76 and "pacing" in t and "duty" not in t["read_interval"]
        assert ("preparation" in t) == (mode == "G")
        if mode == "G":
            prep = t["preparation"]
            assert prep["depth"] == 16 and prep["total"] == gets + sets
            assert 0 <= prep["overdue"] <= prep["deferred"] <= prep["total"]
    for table in "\n".join(tables(rows)).split("\n\n"):
        if any(field in table for field in ("Client CPUs", "Values generated", "Minimum SETs by deadline")):
            assert table in payload_report
    return rows


span_payload = payload_runs("span", "FGGFGFFG", 16000, 976000, 144000, 999)
assert all(t["prefix"]["full_spans"] == 6 and t["turnover"]["by_second"] == 10
           and t["turnover"]["gets"] == 840000 and t["missed"] == 0
           and t["settlement"]["changed"] == 16000 and t["settlement"]["repeated"] == 128000
           and not t["read_interval"]["delay"]["blocked"] for t in span_payload)
for mode, late, rtt in (("F", 105, 75), ("G", 67, 53)):
    group = [t for t in span_payload if t["trial"].endswith(mode)]
    assert sum(t["late"] for t in group) == late
    assert sum(t["read_interval"]["delay"]["rtt_only"] for t in group) == rtt
    assert all(not t.get("preparation", {}).get("deferred") for t in group)
for i in range(0, 8, 2):
    f, g = sorted(span_payload[i:i+2], key=lambda t: t["trial"][-1])
    assert 87.5 <= round(100*(1 - g["dispatch_p99_ms"]/f["dispatch_p99_ms"]), 1) <= 90.6
    assert abs(g["p99_ms"] - f["p99_ms"]) < .0009 and g["rtt_p99_ms"] > f["rtt_p99_ms"]


fast_payload = payload_runs("fast", "FGGF", 1_000_000, 2_112_000, 288000, 18000)
for table in "\n".join(tables(fast_payload)).split("\n\n"):
    if any(k in table for k in ("Peak read-only second", "Cleaning GET", "First GET p99", "GETs ≥250")):
        assert table in payload_report
for t in fast_payload:
    r = t["read_interval"]
    assert t["seconds"] == 150 and not t["missed"] and not t["turnover"]
    assert t["settlement"]["changed"] == 288000 and not t["settlement"]["repeated"]
    assert r["indices"] == list(range(1, 19)) and r["quiet_indices"] == list(range(20, 30))
    assert r["pause_peak"]["second"] == 67 and r["pause_peak"]["commits"] > 0
    assert t.get("preparation", {}).get("deferred", 0) == 0
assert [t["late"] for t in fast_payload] == [72, 171, 160, 85]
peak = [t["read_interval"]["pause_peak"] for t in fast_payload]
assert [w["late"] for w in peak] == [2, 97, 70, 2]
assert [w["prior_waits"] for w in peak] == [(0, 0), (62, 62), (29, 41), (0, 0)]
for f, g in (fast_payload[:2], fast_payload[:1:-1]):
    assert g["p99_ms"] < f["p99_ms"] and g["late"] > f["late"]
    assert g["dispatch_p99_ms"] < .11*f["dispatch_p99_ms"]

# Changing the worker assignment or moving counters between modes invalidates the pair.
with tempfile.TemporaryDirectory() as tmp:
    pair = Path(tmp)/"payload"
    for name in ("1-F", "2-G"):
        shutil.copytree(payload_records/"span"/name, pair/name)
    compare(pair, "FG")
    path = pair/"2-G"/"verified.json"
    saved = json.loads(path.read_text())
    for change in ("cpu", "counters", "missing"):
        row = deepcopy(saved)
        if change == "cpu":
            row["placement"]["client"] = [11, 13]
        elif change == "counters":
            row["recovered"]["preparation"]["deferred"] += 1
        else:
            del row["recovered"]["preparation"]
        path.write_text(json.dumps(row))
        reject(lambda: compare(pair, "FG"))
    path.write_text(json.dumps(saved))
    path = pair/"1-F"/"verified.json"
    row = json.loads(path.read_text())
    row["recovered"]["preparation"] = saved["recovered"]["preparation"]
    path.write_text(json.dumps(row))
    reject(lambda: compare(pair, "FG"))


# One late GET waited behind a SET. One on-time GET waited behind a GET.
waits = dict(GET=dict(samples=2), SET=dict(samples=1),
             GET_SUM=dict(dispatch_ns=120000, rtt_ns=290000, elapsed_ns=410000),
             DISPATCH=dict(after_get=1, after_set=1, blocked_ns=70000, other_ns=50000),
             GET_LATE=dict(rtt_only=0, dispatch_only=0, both=0, combined=1,
                           dispatch_ns=110000, rtt_ns=200000, blocked=1, blocked_ns=61000))
check_waits(waits, 1)
for field, value in (("blocked", 2), ("blocked_ns", 0), ("blocked_ns", 70001), ("blocked_ns", 59999)):
    invalid = deepcopy(waits)
    invalid["GET_LATE"][field] = value
    reject(lambda: check_waits(invalid, 1))


with tempfile.TemporaryDirectory() as tmp:
    folder = Path(tmp)/"pilot"
    shutil.copytree(records/"pilot", folder)
    log = folder/"2-E"/"stream.txt"
    valid = log.read_text()
    for old, new in [
        ("after_get=0", "after_get=1"),
        (" blocked=0 ", " blocked=1 "),
        ("read_seconds=4", "read_seconds=3"),
        ("live_format=4", "live_format=2"),
        ("PHASE index=2", "PHASE index=3"),
        ("PHASE index=2 gets=12000", "PHASE index=2 gets=12001"),
        ("last_set_ns=0 ", "last_set_ns=1 "),
        ("WINDOW second=7 gets=3000 sets=0", "WINDOW second=7 gets=2550 sets=450"),
    ]:
        assert old in valid
        log.write_text(valid.replace(old, new, 1))
        reject(lambda: verify(log))
    log.write_text(valid)
    path = folder/"2-E"/"verified.json"
    base = json.loads(path.read_text())
    for keys in [("start_ns",), ("written", 1), ("samples", 0, "sets", 0),
                 ("samples", 0, "start_ns"), ("samples", -1, "owners", 2, "ring_data_pages"),
                 ("samples", -1, "owners", 1, "ring_cleanup_pending"),
                 ("samples", -1, "owners", 2, "publishing"),
                 ("samples", -1, "owners", 1, "ring_async_commits")]:
        broken = deepcopy(base)
        p = broken["read_interval"]
        for key in keys[:-1]:
            p = p[key]
        p[keys[-1]] += 10**10 if keys[-1] == "start_ns" else 1
        path.write_text(json.dumps(broken))
        reject(lambda: compare(folder, "HE"))
    # A read in flight on a quiet owner must not masquerade as an append.
    owner = base["read_interval"]["samples"][-1]["owners"][0]
    owner["inflight"] = 1 - owner["inflight"]
    path.write_text(json.dumps(base))
    compare(folder, "HE")
