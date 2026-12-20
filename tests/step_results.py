# SPDX-License-Identifier: BUSL-1.1
"""Check recovery, clock domains, deadline accounting and held-out predictions."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import step_report as report
import step_control as control
from guest_period import BASE, NS, near_minute
from arrival_period import band, examine


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"bad evidence accepted by {fn.__name__}")


def results(stem):
    path = repo/"docs"/"results"/f"docker-{stem}.jsonl"
    return list(map(json.loads, path.read_text().splitlines()))


assert near_minute(BASE-NS) and not near_minute(BASE+NS)
assert near_minute(BASE+61*NS-1) and not near_minute(BASE+61*NS)
intervals = [(0, 500000), (500000, 900000), (1100000, 1500000)]
gaps = report.Gaps(intervals)
assert not gaps.hits(900000, 1100000) and gaps.hits(900000, 1100001)
assert not gaps.hits(500000, 500000)
reject(report.Gaps, [(0, 2), (1, 3)])
assert report.simultaneous([intervals, [(250000, 750000), (1100000, 1349999)]], 0, 1500000) == [
    (250000, 500000), (500000, 750000)]
assert not report.simultaneous([intervals, []], 0, 1500000)
# Crossing exactly at admission. No I/O and no handoff for an inline read.
totals = {name: dict(first=0, alone=0, ns=0) for name in report.STAGES}
record = [0]*19
record[5] = record[6] = 250000
record[11] = 300000
report.crossing(totals, 0, 0, 0, record, 310000)
assert totals["admission"] == dict(first=1, alone=1, ns=250000)
assert sum(v["first"] for v in totals.values()) == 1 and not totals["io"]["ns"]
reject(report.crossing, totals, 0, 0, 250001, record, 310000)

# A wraparound band learned on seconds 1–2 must miss a shift on seconds 3–4.
assert band([98, 99, 0, 1, 2], 100, 4) == (98, 4)
reject(band, [], 100, 4)
reject(band, [10], 100, 100)
lines = ["keys=2 rate=1000 seconds=4 clients=2"]
for j in range(4000):
    due = j*1000000
    late = j%10 in ((9, 0) if j < 2000 else (4, 5))
    end = due+(250000 if late else 100000)
    lines.append(f"CLIENT {1+j%2} {j//2} GET {due} {due} {end}")
fit = examine(lines, "30000/3", 2000, 2)
assert fit["start_ns"] == 9000000 and fit["train_misses"] == fit["train_hits"] == 400
assert fit["inside"]["n"] == 400 and not fit["inside"]["late"] and fit["outside"]["late"] == 400
extra = [lines[0]] + [line+f" {line.split()[-1]} 10" for line in lines[1:]]
assert examine(extra, "30000/3", 2000, 2) == fit
for broken in (lines[:-1], lines[1:], lines[:1]+lines[2:], lines[:1]+lines,
               [lines[0], lines[1].replace("GET", "REFUSED")]+lines[2:],
               [lines[0], lines[1]+" 10 11"]+lines[2:]):
    reject(examine, broken, "10000", 2000, 2)
reject(examine, lines, "10000", 10000, 2)
reject(examine, lines, "10000", 2000, 4)

# Ignore a read on another owner and commands starting just outside the
# issue window. Reject an inference when two slow reads start inside it.
edge = dict.fromkeys(report.EDGE_FIELDS, 0)
get = [0]*25
get[4], get[20], get[7], get[8], get[11] = 1, 150, 200, 500000, 550000
read = (150, 400000, 2, 380000, 300000)
io = [[read], [(149, 400000, 2, 380000, 300000), (201, 400000, 2, 380000, 300000)]]
report.at_deadline(edge, get, 250000, io, 600000, 590000, 100000)
assert edge["no_slow"] == 1
io[1].insert(1, read)
report.at_deadline(edge, get, 250000, io, 600000, 590000, 100000)
assert edge["inside"] == edge["pending"] == edge["long"] == 1
io[1].insert(2, (200, 400000, 2, 380000, 300000))
report.at_deadline(edge, get, 250000, io, 600000, 590000, 100000)
assert edge["ambiguous"] == 1
get[12] = 650000
report.at_deadline(edge, get, 600000, io, 600000, 600000, 250000)
assert edge["send"] == edge["poll_long"] == edge["early"] == 1

# A silent interval spans two exchanges. A successor waits only for the
# shortened SET. The last GET is idle again and cannot move before its due time.
tiny = [(True,0,350000), (False,350000,400000), (False,400000,410000)]
base = report.replay_silence(tiny, 0, [], 250000, lanes=1)
assert base["late"] == 2 and base["removed_ns"] == 0
shrunk = report.replay_silence(tiny, 300, [(50300, 380300)], 250000, lanes=1)
assert shrunk["late"] == 0 and shrunk["removed_ns"] == 330000 and shrunk["max_ns"] == 20000
assert report.replay_silence(tiny, 300, [(50300,380300)], 1000000, lanes=1) == base
reject(report.replay_silence, tiny, 0, [(0, 300000), (290000, 540000)], 250000, 1)

runs, pilot, controls = map(results, ("steps", "steps-pilot", "step-controls"))
report.verify(runs, False)
report.verify(pilot, True)
control.check_all(controls)
reject(report.verify, runs[::-1], False)
reject(report.verify, [dict(runs[0], checked=0)]+runs[1:], False)
reject(control.check_all, controls[::2])
bad = deepcopy(controls)
bad[0]["workers"][0]["gaps"][0][1] = 249999
reject(control.check_all, bad)
bad = deepcopy(runs[2])
bad["progress"]["server"]["client"] = runs[3]["progress"]["server"]["client"]
reject(report.verify_progress, bad, False, False)
for path in (("server", "all", "bounds", 0, 0), ("crossings", "io", "first"),
             ("server", "all", "quiet", "all", "count"), ("baseline", "max_ns"), ("edges", "send"),
             ("rest", "n"), ("tail_split", 1), ("full", "extreme")):
    bad = deepcopy(runs[4])
    part = bad["progress"]
    for k in path[:-1]:
        part = part[k]
    part[path[-1]] += 1
    reject(report.verify_progress, bad, True, True)

values = list(map(control.measure, controls))
assert [sum(v[k] for v in values) for k in ("long", "minute", "hit", "outside", "throttled")] == [
    252, 252, 2407, 2415, 0]
assert sum(row["checked"] for row in pilot+runs) == 109480
assert sum(r["progress"]["verified"] for r in runs if "progress" in r) == 60656
linux = [r["progress"] for r in runs if "train" in r]
assert sum(a["full"]["late"] for a in linux) == 49273
assert sum(a["rest"]["late"] for a in linux) == 20397
assert linux[1]["minute"]["extreme"] == 4684 and linux[1]["minute"]["prior_extreme"] == 4640
joint = linux[1]["server"]["all"]
assert joint["ms"] == joint["minute"] == 31 and joint["duration_ns"] == 9961541 and not joint["recorded"]
assert joint["quiet"]["all"]["p99_ns"] == 48955391 and joint["quiet"]["all"]["extreme"] == 1806
assert sum(a["crossings"]["io"]["first"] for a in linux[2:]) == 7425
assert sum(a["crossings"]["reply"]["first"] for a in linux[2:]) == 6194
assert sum(a["edges"]["no_slow"] for a in linux[2:]) == 3986
assert sum(a["edges"]["pending"] for a in linux[2:]) == 3439
assert sum(a["edges"]["inside"] for a in linux[2:]) == 439
doc = (repo/"docs"/"guest-period.md").read_text()
for method in (report.table, report.partitions, report.deadlines, report.edges, report.contributions):
    assert "\n".join(method(runs)) in doc
assert "\n".join(control.table(controls)) in doc
print("Verified both client paths, recovery ledgers, deadline crossings and CPU-only timing windows")
