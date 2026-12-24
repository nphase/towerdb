# SPDX-License-Identifier: BUSL-1.1
"""Check full-value queue attribution, synthetic stalls and archived counts."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import gzip
import json
import random
import shutil
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import onset_report as o


def rejects(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted a bad queue")


def synthetic(pairs, writes=(), gaps=(), start=0):
    ops = bytearray([1])*(start+o.LANES*len(pairs))
    for i in writes:
        ops[start+o.LANES*i] = 0
    totals = [[0]*len(o.FIELDS) for _ in range(1+len(ops)//o.RATE)]
    heads = []
    _, stats, onset = o.replay(start, pairs, ops, totals, heads, gaps, gaps)
    return stats, heads, onset, totals


# A SET finishes exactly at the floor. Its first blocked GET needs its
# own work to cross the same threshold. A new stall is also a follower.
f, ms = o.FLOOR, o.STRIDE
stats, heads, onset, totals = synthetic([(0, f), (ms, 0), (0, 5*ms), (0, 1)], (0,),
                                      [(0, f)], start=0)
assert stats["slow"] == 3 and stats["prior"] == 1 and not stats["solo"]
assert stats["sets"] == stats["first"] == stats["joint"] == 0
assert stats["gets"] == 2 and stats["dispatch"] == 3
assert heads[0][4:] == [2, 2, 2*(f-ms)] and heads[1][4:6] == [1, 1]
assert onset["crosses_set"] and onset["direct"] and not onset["before"]
assert onset["needed"] == 1
assert o.coincidence([{1,2,3,4}, {2,3,4}, {3,4}, {4}]) == [10, 1, 1, 1, 1]
lanes = [[(2, 9, 0)], [(2, 7, 1), (8, 10, 17)], [(3, 8, 2)]]
owners = [0]*18
owners[2] = 1
evidence = o.witnesses(lanes, owners, 0, 2, 10)
assert evidence["worker"] and not evidence["owner"] and not evidence["matched"]
owners[2] = 0
assert o.witnesses(lanes, owners, 0, 2, 10)["matched"]
assert not o.witnesses(lanes, owners, 0, 3, 10)["any"]
owners[2] = 1
assert not o.witnesses(lanes, owners, 0, 1, 10)["matched"]
assert o.witnesses(lanes, owners, 0, 1, 10)["owner"]
assert o.overlap([(0, 8), (12, 20)], 2, 17) == 11
assert o.overlap([(0, 8), (12, 20)], 8, 12) == 0
# A queue with no 5 ms individual cost can still exceed the incident
# floor. Carry its start and eligibility across a one-second boundary.
many = [(0, 2*ms)]*80
stats, heads, onset, totals = synthetic(many, start=o.RATE-o.LANES)
assert not heads and onset["repeated"] and stats["slow"] == 34
assert onset["needed"] == 47 and onset["over"] == 47
assert stats["first"] == 34 and not stats["gets"] and stats["sets"] == 34
assert [t[0] for t in totals] == [1, 79]
rejects(synthetic, [(0, ms), (0, f)])
rejects(synthetic, [(0, f), (-1, 10)])
rejects(synthetic, [(0, 1)])
# Compare against a direct recomputation from absolute completions.
rng = random.Random(43)
for trial in range(100):
    pairs = [(rng.randrange(2*ms), rng.randrange(2*ms)) for _ in range(100)]
    pairs[0] = (f if trial%2 else 0, 6*ms)
    writes = {i for i in range(100) if rng.randrange(100) < 15}
    stats, heads, onset, totals = synthetic(pairs, writes)
    for key in ("slow", "sets", "gets", "reply", "first", "dispatch"):
        t = n = 0
        for i,(d,r) in enumerate(pairs):
            if key == "reply":
                r = min(r,ms)
            if key == "dispatch":
                d = min(d,ms)
            delta = d+r
            if (key == "sets" and i in writes or key == "gets" and i not in writes or
                    key == "first" and i == 0):
                delta = min(delta, ms)
            t = max(i*ms,t)+delta
            if i not in writes:
                n += t-i*ms >= f
        assert stats[key] == n

with redirect_stdout(StringIO()) as output:
    o.report()
doc = (ROOT/"docs/queue-onset.md").read_text()
tables = output.getvalue().strip().split("\n\n")
assert len(tables) == 8 and all(t in doc for t in tables)
with tempfile.TemporaryDirectory() as tmp:
    name = "protect-onset-2"
    folder = Path(tmp)/name
    shutil.copytree(o.ARCHIVE/name, folder)
    rejects(o.inspect, folder, False)
    client = (folder/"client").read_text()
    lines = client.splitlines()
    pos = next(i for i,line in enumerate(lines) if line.startswith("WATCH "))
    watch = json.loads(lines[pos][6:])
    watch["exchanges"][0][4] += 1
    lines[pos] = "WATCH "+json.dumps(watch)
    (folder/"client").write_text("\n".join(lines)+"\n")
    rejects(o.inspect, folder, True)
    (folder/"client").write_text(client)
    outside = (folder/"outside").read_text()
    (folder/"outside").write_text(outside.rsplit("\n",2)[0]+"\n")
    rejects(o.inspect, folder, True)
    (folder/"outside").write_text(outside)
    with gzip.open(folder/"queues.jsonl.gz", "rt") as src:
        first = src.readline()
    with gzip.open(folder/"queues.jsonl.gz", "at") as sink:
        sink.write(first)
    rejects(o.inspect, folder, True)
