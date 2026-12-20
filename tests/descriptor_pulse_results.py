# SPDX-License-Identifier: BUSL-1.1
"""Check descriptor timing, triggered holds and client recovery evidence."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from descriptor_cadence import counts, observe
from cleanup_pulses import progress as cleanup_progress, table as cleanup_table, verify_backlog, verify_cleanup
from cycle_report import class_order, reuse_order, timeline_order
from descriptor_load import calendar, loads, measured as measure_load, table as load_table
from descriptor_timeline import (inputs as timeline_inputs, replays as timeline_replays, table as timeline_table,
                                 verify as verify_timeline, verify_all as verify_timelines)
from publication_classes import (check_classes, counts as class_counts, label, replays, set_overlaps,
                                 table as class_table, verify_all as verify_classes)
from cycle_ledger import expires, requests
from descriptor_pulses import (LENGTH, PULSE, ROUNDS, delays, holds, plan, table, union_time,
                               verify, verify_all)


def reject(call, *args):
    try:
        call(*args)
    except ValueError:
        return
    raise AssertionError("invalid pulse evidence accepted")


data = repo/"docs/results"


def rows(name):
    return list(map(json.loads, (data/(name+".jsonl")).read_text().splitlines()))


# Ordinary starts and leaders use the same half-open windows and publication counts.
c = counts()
observe(c, 50000, "E", 1000000, 10)
observe(c, 250000, "S", 999999, 0)
assert c == dict(total=2, previous_set=1, under_50us=0, under_250us=1, recent_slow=1,
                 completed=[1]+[0]*8+[1])
remote = rows("gce-descriptor-cadence")
progress = json.loads((data/"gce-descriptor-progress.json").read_text())
assert len(remote) == 10 and sum(r["cleaning"]["total"] for r in remote) == 1019480
for r, measured in zip(remote, progress, strict=True):
    assert (r["trace"], r["observers"]) == (measured["trace_sha256"], measured["observer_sha256"])
    assert r["leading"]["total"] == sum(g["details"][0][0] == "cleaning" for g in measured["groups"])
    for k in ("cleaning", "leading"):
        c = r[k]
        assert c["total"] == sum(c["completed"]) and min(c["completed"]) >= 0
        assert 0 <= c["under_50us"] <= c["under_250us"] <= c["total"]
        assert max(c["recent_slow"], c["previous_set"]) <= c["total"]
two = [remote[i-5] for i in (5, 6, 7, 10)]
for k, expected in (("cleaning", (404685, 308751, 276244, 403485, 23456)),
                    ("leading", (1650, 1212, 1129, 1650, 100))):
    assert tuple(sum(r[k][field] for r in two) for field in
                 ("total", "previous_set", "under_50us", "under_250us", "recent_slow")) == expected

# Overlaps on multiple owners can cover any part of one client wait only once.
area = union_time([(15, 21), (10, 20), (12, 14), (26, 30)])
assert [area(i) for i in (9, 10, 13, 20, 21, 25, 27, 35)] == [0, 0, 3, 10, 11, 11, 12, 15]
assert union_time([])(9999) == 0

doc = (repo/"docs/descriptor-pulses.md").read_text()
runs = []
for suite in ("pilot", "pulses", "pairs", "repeat"):
    trial = rows("docker-descriptor-"+suite)
    pilot = suite == "pilot"
    verify_all(trial, pilot, suite == "pairs")
    assert "\n".join(table(trial, pilot)) in doc
    runs.extend(trial)
assert len(runs) == 42 and sum(r["checked"] for r in runs) == 328440
assert sum(r["LOAD"]["completed"] for r in runs) == 8064000
assert sum(r["SET"]["samples"] for r in runs) == 1209600
assert len({r["digest"] for r in runs}) == 1
assert all(not r["CAPACITY"]["refused"] and r["GET"]["p99_ns"] >= 250000 for r in runs)
assert len({r["holds"]["trace"] for r in runs}) == len(runs)
assert len({r["client"]["trace"] for r in runs if "client" in r}) == 32

def triggered(mode):
    return [r["client"] for r in runs if "client" in r and r["case"].split("-")[1] == "dpulse"+mode]


floor = 47185920
paired = triggered("burstpair")
assert len(paired) == 2 and sum(c["during"]["extreme"] for c in paired) == 5520
assert sum(c["during"]["prior"] for c in paired) == 5398
assert all(60000000 <= c["during"]["p99_ns"] < 67000000 for c in paired)
assert sum(c["total"]["extreme"] for c in triggered("spacedpair")) == 0
assert sum(w["p99_ns"] >= floor for c in paired for w in c["windows"][:8:2]) == 7
assert all(w["p99_ns"] < 570000 for c in paired for w in c["windows"][1:8:2])
for r in runs:
    if r["case"].split("-")[1] in ("dpulseburstpair", "dpulsespacedpair"):
        d = r["holds"]
        bound = 280000000 if "burstpair" in r["case"] else 10**9
        for i, group in enumerate(d["schedule"][1::2]):
            assert max(owner[2] for owner in group) - d["origin"] - 2*i*10**9 < bound
assert all(1700000 < c["during"]["p99_ns"] < 1720000 for c in triggered("spacedpair"))
for mode, crossed in (("burst", 0), ("solo", 32), ("spaced", 2), ("plain", 1)):
    seconds = [w for c in triggered(mode) for w in c["windows"][:-1]]
    assert len(seconds) == 32 and sum(w["p99_ns"] >= floor for w in seconds) == crossed
assert [a["during"]["p99_ns"] < b["during"]["p99_ns"]
        for a, b in zip(triggered("paced"), triggered("burst"), strict=True)] == [True, True, True, False]

# Exercise the binary reader without requiring SPDK in this test.
row = next(r for r in runs if "pulseburstpair" in r["case"])
records = []
for owner in range(4):
    seq = 3000
    values = delays(row["case"])
    origin = row["start_ns"] + 100000
    for i in range(ROUNDS):
        if not i%2:
            now = origin + i*10**9
        for ns in values:
            records.append([origin, seq, now, ns, now+ns])
            now += ns + 200
            seq += 1


def pack():
    return b"".join(PULSE.pack(*a) for a in records)


receipt, spans = holds(row, pack())
assert receipt["requested_ns"] == 120667331 and len(spans) == 4*LENGTH*ROUNDS
reject(holds, row, pack()[:-1])
for offset, field, delta in ((LENGTH, 1, 1), (3, 3, 1), (4, 4, -1), (-1, 0, 10), (6, 2, -300)):
    records[offset][field] += delta
    reject(holds, row, pack())
    records[offset][field] -= delta
for path in [("client", "total", "p99_ns"), ("client", "windows", 0, "extreme"),
             ("holds", "requested_ns"), ("holds", "stride"), ("holds", "schedule", 1, 0, 0),
             ("info", "group_sets"), ("info", "pace_reclaim"), ("checked",)]:
    bad = deepcopy(row)
    part = bad
    for field in path[:-1]:
        part = part[field]
    part[path[-1]] += 1
    reject(verify, bad, False)

# Compare identical descriptor pressure with two cleanup widths and an
# independent control for reuse. Keep slow full runs in the register.
doc = (repo/"docs/cleanup-pulses.md").read_text()
width = rows("docker-descriptor-width")
reuse = rows("docker-descriptor-reuse")
for batch, enabled in ((width, False), (reuse, True)):
    verify_cleanup(batch, enabled)
    reject(verify_cleanup, batch[::-1], enabled)
    assert "\n".join(cleanup_table(batch, enabled)) in doc
    assert "\n".join(cleanup_progress(batch)) in doc
    assert all(not r["CAPACITY"]["refused"] and r["GET"]["p99_ns"] >= 250000 for r in batch)
assert len(width+reuse) == 24 and len({r["client"]["trace"] for r in width+reuse}) == 24
assert len({r["digest"] for r in width+reuse}) == 1
assert sum(r["checked"] for r in width+reuse) == 187680
assert sum(r["SET"]["samples"] for r in width+reuse) == 691200
assert sum(r["LOAD"]["completed"] for r in width+reuse) == 4608000
for mode, late, queued, unsent, replies, released in (
        ("burst4", 4995, 5216, 5180, 3627, 4619), ("paced7", 2, 890, 873, 4391, 4322)):
    pair = [r for r in width if mode in r["case"]]
    assert sum(r["client"]["during"]["extreme"] for r in pair) == late
    pts = [p for r in pair for p in r["backlog"]]
    assert len(pts) == 8
    assert sum(p[-1]["get"][0]-p[-1]["get"][2] for p in pts) == queued
    assert sum(p[-1]["get"][0]-p[-1]["get"][1] for p in pts) == unsent
    assert sum(p[-1]["set"][2]-p[0]["set"][2] for p in pts) == replies
    assert sum(sum(p[-1]["released"]) for p in pts) == released


def traffic(enabled, key):
    return sum(o["ring_"+key] for r in reuse if r["info"]["reuse_reclaim_reads"] == enabled
               for o in r["info"]["owners"])


for enabled, pages, reads, reused, retired in ((0, 2524953, 842015, 0, 1900762), (1, 1904151, 690599, 625839, 1904033)):
    assert traffic(enabled, "reclaim_read_pages") == pages
    assert traffic(enabled, "async_reads") == reads
    assert traffic(enabled, "reclaim_reused_pages") == reused
    assert traffic(enabled, "retired_pages") == retired

worst = max(reuse, key=lambda r: r["GET"]["p99_ns"])
silence = worst["silence"]
assert worst["case"] == "cycle-dpulsepacedread7-7820-packed-1"
assert worst["client"]["during"]["extreme"] == 0
assert worst["client"]["total"]["extreme"] == 6423 and worst["client"]["total"]["prior"] == 6408
assert len(silence["pending"]) == 20 and silence["end"]-silence["start"] == 65630000
assert silence["start"] > worst["holds"]["origin"]+8*10**9
assert [max(p[4] for p in silence["pending"] if p[0]%2 == worker)
        for worker in range(2)] == [49134958, 14467750]

for path in [("info", "wide_reclaim"), ("info", "reuse_reclaim_reads"),
             ("info", "owners", 0, "ring_wide_commits"), ("info", "owners", 0, "ring_reclaim_read_pages"),
             ("info", "owners", 0, "ring_reclaim_reused_pages"), ("silence", "end"),
             ("backlog", 0, 2, "get", 0), ("backlog", 0, 4, "released", 0)]:
    bad = deepcopy(reuse)
    part = bad[2]
    for field in path[:-1]:
        part = part[field]
    part[path[-1]] = -1
    reject(verify_cleanup, bad, True)

interrupted = json.loads((data/"docker-descriptor-reuse-interrupted.json").read_text())
assert [r["case"] for r in interrupted["completed"]] == reuse_order()[:5]
for r in interrupted["completed"]:
    verify(r, False)
    verify_backlog(r)
assert interrupted["case"] == reuse_order()[5]
assert "lane=3 seq=8907 GET premature expiry key_id=642 version=176643 ttl_ms=100 prior_miss=0" in interrupted["error"]
assert "set_to_reply_ns=93773541 ack_to_get_ns=93691333 client_wall_ms=106" in interrupted["error"]
get = 8907*20+2
changes = [(i, put) for i, (k, put) in enumerate(requests(7820, get+1)) if k == 642]
assert changes[-1] == (get, False) and max(i for i, put in changes if put) == 176642 and expires(176643)

idle = rows("docker-reclaim-reuse")
assert len(idle) == 8
for i, row in enumerate(idle):
    width, enabled = (7 if i >= 4 else 4), bool(i%2)
    runtime = "seastar" if i%4 >= 2 else "native"
    pages = sum(min(3*width, n) for n in range(3067, 0, -width))
    commits = (3067+width-1)//width
    read = 3067 if enabled else pages
    assert row == dict(runtime=runtime, width=width, reuse=enabled, verified=3067,
                       written=1+3*3067+commits, commits=commits, read_pages=read,
                       reused_pages=pages-read, reads=(767, 765, 876, 438)[(i//4)*2+int(enabled)])

# The interval is half open. Exact peaks and bounds agree on the sparse
# case and a 240 ms boundary belongs to only one side of the window.
assert measure_load([], 240) == (0, 0, 0)
assert measure_load([(0, 10), (239999999, 13), (240000000, 20)], 240) == (33, 33, 43)
peaks = list(loads())
assert [r[0] for r in peaks] == list(range(5, 15))
assert max(r[2][0][0] for r in peaks if r[1] == 512) < 3700000
assert 121000000 < max(r[3][0][0] for r in peaks) < 122000000
assert 462000000 < max(r[3][1] for r in peaks) < 463000000
costs = delays(class_order()[1])*2
assert sum(costs) == 241334662 and sum(t for t in costs if t >= 250000) == 237516692

# Earlier holds may overlap only part of the SET queue. The final hold
# must be entirely within the descriptor stage of the same SET.
x = [0]*25
x[5], x[16], x[6], x[9], x[10] = 4, 9, 24, 35, 40
spans = [(1, 7, 3), (8, 12, 1), (12, 15, 3), (21, 28, 2), (36, 40, 1)]
ends = [e for _, e, _ in spans]
assert set_overlaps(x, (spans, ends)) == (3, 3, 3, 4)
x[16] = 0
assert set_overlaps(x, (spans, ends)) == (4, 3, 6, 4)
x[10] = 39
reject(set_overlaps, x, (spans, ends))

classes = rows("docker-descriptor-classes")
verify_classes(classes)
reject(verify_classes, classes[::-1])
assert len({r["decisions"]["trace"] for r in classes}) == 16
assert len({r["classes"]["trace"] for r in classes}) == 16
assert len({r["digest"] for r in classes}) == 1
assert all(not r["CAPACITY"]["refused"] and r["GET"]["p99_ns"] >= 250000 for r in classes)
assert sum(r["checked"] for r in classes) == 125120
assert sum(r["SET"]["samples"] for r in classes) == 460800
assert sum(r["LOAD"]["completed"] for r in classes) == 3072000
assert sum(o["ring_async_commits"] for r in classes for o in r["info"]["owners"]) == 333336
assert {k: sum(r["decisions"]["ttl"][k] for r in classes) for k in classes[0]["decisions"]["ttl"]} == dict(
    sets=28800, reads=121312, misses=116792, uncertain=26, at_deadline=4, last_live=30)
for r in classes:
    for i, group in enumerate(r["holds"]["schedule"][1::2]):
        assert max(x[2] for x in group)-r["holds"]["origin"]-i*2*10**9 < 682000000
    if label(r).startswith(("set-", "clean-", "plain-")):
        assert r["decisions"]["budget"]["extreme"] == 0
watched = [r["decisions"]["watched"] for r in classes]
assert all(w["kind"] == "inline_miss" and w["owner"] == 1 for w in watched)
assert min(w["wall_ms"] for w in watched) == 217 and max(w["wall_ms"] for w in watched) == 245
four = [r["decisions"] for r in classes if label(r) == "all-4"]
assert [sum(d["budget"][k] for d in four) for k in ("n", "extreme", "prior", "from_set")] == [
    26112, 5316, 5203, 3956]
assert [sum(v) for v in zip(*(d["budget"]["roots"] for d in four))] == [0, 2881, 2274, 161, 0]
assert [sum(d["replay"][k]["extreme"] for d in four) for k in (
    "prior_set", "cleanup", "expiry", "own", "prior", "both", "instant_set")] == [646, 169, 4133, 1873, 1, 0, 0]
worst = max(classes, key=lambda r: r["GET"]["p99_ns"])
assert label(worst) == "all-7" and worst["decisions"]["budget"]["roots"] == [3264, 0, 0, 0, 0]
start = worst["backlog"][-1][0]
assert [start[k][0]-start[k][2] for k in ("get", "set")] == [3664, 653]
assert worst["decisions"]["windows"][2]["extreme"] == 5471
for path, delta in (
    (("classes", "owners", 0, "events", 0, "counts", 2), 1),
    (("classes", "owners", 0, "events", 0, "last"), 1),
    (("classes", "owners", 1, "events", 1, "ns", 1), 1),
    (("classes", "owners", 2, "events", 0, "groups", 7), 3),
    (("decisions", "ttl", "at_deadline"), 192000),
    (("decisions", "watched", "wall_ms"), 1),
    (("decisions", "budget", "roots", 1), 1),
    (("decisions", "replay", "prior", "extreme"), 5000)):
    bad = deepcopy(classes)
    part = bad[1]
    for k in path[:-1]:
        part = part[k]
    part[path[-1]] += delta
    reject(verify_classes, bad)

failed = json.loads((data/"docker-descriptor-classes-interrupted.json").read_text())
assert [r["case"] for r in failed["completed"]] == class_order()[:11]
for r in failed["completed"]:
    check_classes(r)
assert failed["case"] == class_order()[11]
assert "lane=15 seq=4436 GET expired version returned key_id=7494 version=84815 ttl_ms=100" in failed["error"]
assert "set_to_reply_ns=102058666 ack_to_get_ns=101238207 client_wall_ms=103" in failed["error"]
get = 4436*20+14
changes = [(i, put) for i, (k, put) in enumerate(requests(7820, get+1)) if k == 7494]
assert changes[-1] == (get, False) and max(i for i, put in changes if put) == 84814 and expires(84815)

doc = (repo/"docs/publication-classes.md").read_text()
for render in (class_table, class_counts, replays):
    assert "\n".join(render(classes)) in doc
assert "\n".join(load_table(peaks)) in doc

# Preserve per-owner SSD times including the gaps. The two passes use
# identical windows, in reverse trial order. Zero intervals is a control.
schedules = timeline_order()
calendars = [calendar(c) for c in schedules[:7]]
assert calendars == [calendar(c) for c in schedules[7:][::-1]]
assert [c["pages"] for c in calendars] == [0, 2, 2, 2, 512, 512, 2]
assert [c["offset"]//10**9 for c in calendars] == [0, 1, 1, 1, 44, 51, 1]
assert [sum(map(len, c["windows"])) for c in calendars] == [0, 1141, 1170, 1213, 22, 14, 1233]
for case in schedules:
    text = plan(case)
    assert text.startswith("timed,") and text.endswith(",")
    parts = iter(map(int, text[6:-1].split(",")))
    for group in calendar(case)["windows"]:
        assert [(next(parts), next(parts)) for i in range(next(parts))] == group
    assert next(parts, None) is None
reject(calendar, class_order()[0])

timelines = rows("docker-descriptor-timeline")
verify_timelines(timelines)
reject(verify_timelines, timelines[::-1])
assert len({r["digest"] for r in timelines}) == 1
assert len({r["holds"]["publications"] for r in timelines}) == 14
assert len({r["decisions"]["trace"] for r in timelines}) == 14
assert sum(r["LOAD"]["completed"] for r in timelines) == 2688000
assert sum(r["SET"]["samples"] for r in timelines) == 403200
assert sum(r["checked"] for r in timelines) == 109480
assert all(not r["CAPACITY"]["refused"] and r["GET"]["p99_ns"] >= 250000 for r in timelines)
for path in (("holds", "owners", 0, "counts", 1), ("holds", "owners", 0, "max_extra_ns"),
             ("holds", "requested_ns"), ("client", "during", "n"), ("decisions", "budget", "prior")):
    bad = deepcopy(timelines[1])
    part = bad
    for field in path[:-1]:
        part = part[field]
    part[path[-1]] = 10**12
    reject(verify_timeline, bad)
doc = (repo/"docs/descriptor-timeline.md").read_text()
assert "\n".join(timeline_inputs()) in doc
assert "\n".join(timeline_table(timelines)) in doc
assert "\n".join(timeline_replays(timelines)) in doc

assert sum(r["client"]["during"]["n"] for r in timelines) == 1523200
assert all(r["client"]["during"]["extreme"] == 0 for r in timelines)
owners = [o for r in timelines for o in r["holds"]["owners"]]
assert [sum(o["counts"][i] for o in owners) for i in range(3)] == [5851, 653, 170]
assert sum(o["requested_ns"] for o in owners) == 8556774510
assert sum(o["extra_ns"] for o in owners) == 31999546
assert max(o["max_extra_ns"] for o in owners) == 743169
assert sum(r["decisions"]["ttl"]["reads"] for r in timelines) == 106148
assert sum(r["decisions"]["ttl"]["uncertain"] for r in timelines) == 4
assert sum(r["client"]["total"]["extreme"] for r in timelines) == 6212
later = timelines[10]
post = later["after"]
assert (post["n"], post["prior"]) == (6212, 6169)
assert post["first"]*62500-post["released"] == 2354531955
assert len(post["caught"]) == 20
assert min(j*62500 for j, _ in post["caught"]) >= later["holds"]["origin"]+10348000000
assert [g["end"]-g["start"] for g in post["gaps"]] == [18633541, 15113166, 11033167]
assert [len(g["pending"]) for g in post["gaps"]] == [3, 20, 20]
assert [sorted(p[2] for p in g["pending"]) for g in post["gaps"][:2]] == [
    [1, 4, 4], [1]*7+[2]*11+[3]*2]
for g in post["gaps"]:
    assert {p[0]%2 for p in g["pending"]} == {0, 1}
    assert all(p[5] <= g["start"] and g["end"] <= p[6] for p in g["pending"])
bad = deepcopy(later)
bad["after"]["caught"][1] = bad["after"]["caught"][0]
reject(verify_timeline, bad)
bad = deepcopy(later)
bad["after"]["gaps"][0]["pending"][0][5] = post["gaps"][0]["start"]+1
reject(verify_timeline, bad)
