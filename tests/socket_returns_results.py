# SPDX-License-Identifier: BUSL-1.1
"""Check sparse polling evidence against actual cyclic schedules and saved results."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import socket_returns as s
import request_gaps as gaps
import gap_report


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("incorrect polling evidence accepted")


# Erase arbitrary visits, quantize to allow timestamp ties and clip to
# arbitrary subintervals. A worker tries the target on every full pass.
rng = random.Random(738912)
for trial in range(1500):
    target = rng.randrange(20)
    clock = 0
    checks, events = [], []
    for i in range(rng.randrange(2, 170)):
        lane = (target+2*i)%20
        clock += rng.randrange(5)
        if lane == target:
            checks.append(clock)
        elif rng.randrange(3):
            events.append(clock*40+2*lane+rng.randrange(2))
    if clock < 1:
        continue
    a = rng.randrange(clock)
    b = rng.randrange(a+1, clock+1)
    n, limit = s.visits(target, b-a, s.inside(events, a, b))
    actual = [v for v in checks if a < v < b]
    assert n <= len(actual)
    assert max(y-x for x,y in zip([a]+actual, actual+[b])) <= limit <= b-a

# Two successive visits to one peer force a visit to the target, even
# if the second mark is a verification. Endpoints never count.
events = s.inside([4,44,85,124,165],0,4)
assert s.visits(0,4,events) == (2,2)
assert s.visits(0,4,[44,45]) == (0,4)
assert s.visits(0,4,[44,49+40]) == (0,4)
assert s.visits(0,4,[48,85]) == (1,3)
for events in ([40], [42], [84,44], [4], [164]):
    reject(s.visits, 0, 4, events)

# Independently walk each selected read back through its queue. Compare
# direct intersections with the per-lane prefix-sum implementation.
for nslots in (400, 2000, 8000):
    starts, ends, raw = [], [], bytearray()
    for j in range(nslots):
        ready = max(62500*j, ends[j-20] if j >= 20 else 0)
        a = ready+rng.randrange(200000)
        duration = rng.choice([80000, 300000, 900000, 2400000, 3500000])
        b = a+duration
        gap = rng.randrange(1,duration+1)
        raw.extend(gaps.ROW.pack(gap, rng.randint(a+gap,b)))
        starts.append(a)
        ends.append(b)
    result = gaps.tail(starts, ends, raw)
    chosen = sorted((j for j in range(nslots) if not s.p.is_set(j)),
                    key=lambda j:j*62500-ends[j])[:nslots*85//10000]
    assert len(chosen) == result["count"]
    expected = {op:dict(wait=0,dispatch=0,recorded=0,upper=0) for op in ("GET","SET")}
    for j in chosen:
        due = j*62500
        for i in range(j-20,-1,-20):
            if ends[i] <= due:
                break
            c = expected["SET" if s.p.is_set(i) else "GET"]
            start = max(due, ends[i-20] if i >= 20 else 0)
            gap, stop = gaps.ROW.unpack_from(raw, i*16)
            c["wait"] += ends[i]-start
            c["dispatch"] += max(0,starts[i]-start)
            c["recorded"] += min(gap,max(0,stop-start))
            c["upper"] += min(gap,ends[i]-start)
    assert result["prior"] == expected

# Only classify points in the overlap of all possible clock mappings.
# The client may finish before the server send returns.
for _ in range(500):
    begin, ready, sent = sorted(rng.randrange(20) for _ in range(3))
    low, high = sorted(rng.randint(-6, 6) for _ in range(2))
    a, b = sorted(rng.randrange(21) for _ in range(2))
    stages = gap_report.split(a, b, begin, ready, sent, low, high)
    for left, right in stages:
        if left < right:
            assert a <= left < right <= b
    for t in range(a, b):
        actual = {sum(edge+off <= t for edge in (begin,ready,sent)) for off in range(low,high+1)}
        found = {i for i,(l,h) in enumerate(stages) if l <= t < h}
        assert found == (actual if len(actual) == 1 else set())

# Independent count. Peer 7 has 30 complete exchanges and another
# dispatch strictly after the GET came due, before the earlier SET stages.
image = json.loads((s.ROOT/"gce-pcie-staging.json").read_text())
marks = {i:deadline for i,_,deadline,_ in image["records"] if deadline}
assert marks[928007] < marks[927379]
for delay, expected in ((0,60),(20_000_000,28)):
    first = 927399+delay//62500
    peer = list(range(928007-20, first, -20))
    assert all(j%20 == 7 for j in peer) and 2*len(peer) == expected

remote = list(map(json.loads, (s.ROOT/"gce-socket-returns.jsonl").read_text().splitlines()))
local = list(map(json.loads, (s.ROOT/"docker-socket-returns.jsonl").read_text().splitlines()))
stats = s.remote(remote)
reads = [c for (_,op,_),c in stats.items() if op == "GET"]
assert [sum(c[k] for c in reads) for k in ("total","cyclic","short","either","both")] == [
    1180, 817, 1056, 1112, 780]
assert sum(c["total"] for (_,op,_),c in stats.items() if op == "SET") == 216
assert s.local(local)["forced"] == 229697
for field, value in (("marks", []), ("peaks", [0]*60), ("client", "0"*64)):
    reject(s.remote, [dict(remote[0], **{field:value}), *remote[1:]])
bad = deepcopy(remote)
bad[0]["marks"][0][1].insert(0, 0)
reject(s.remote, bad)
reject(s.local, [dict(local[0], actual=0), *local[1:]])
reject(s.local, local[::-1])

with redirect_stdout(StringIO()) as table:
    s.report()
parts = table.getvalue().strip().split("\n\n")
assert "| Order | 927,399 | 38.438 | 60 | 28 | 0 | 0 |" in parts[0]
doc = (repo/"docs/socket-returns.md").read_text()
assert len(parts) == 3 and all(part in doc for part in parts)
trials = list(map(json.loads, (s.ROOT/"docker-request-gaps.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    gap_report.report(trials)
assert all(part in doc for part in table.getvalue().strip().split("\n\n"))
assert len({r["row"]["digest"] for r in trials}) == 1
assert len({r["recordings"]["client_sha256"] for r in trials}) == 3
for i,r in enumerate(trials):
    tail = r["gaps"]["tail"]
    assert bool(r["row"]["LOAD"]["drain_ns"]) == (i == 0)
    assert 2*r["server"]["overlap"]["work"] > sum(c["recorded"] for c in tail["prior"].values())
    for section, field, invalid in (("row","checked",57999), ("server","width",-1),
                                    ("gaps","GET_gap",1000000), ("recordings","gaps_sha256","")):
        bad = deepcopy(r)
        bad[section][field] = invalid
        reject(gap_report.verify, bad, r["backing"])
print("Checked the original marker bounds, 14 two-host traces, 8 TLS controls and 3 local restarts")
