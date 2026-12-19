# SPDX-License-Identifier: BUSL-1.1
"""Exercise shifted and staggered address schedules and the two local recordings."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import phase_report as p


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid phase data accepted")


for trial in range(1, 17):
    r, mirror = p.layout(trial), p.layout(17-trial)
    assert r["reverse"] != mirror["reverse"]
    for o in range(4):
        for i in (0, 1, 255, 8191, 8192, 29999):
            assert p.phase(r, o, i) == p.phase(mirror, o, i) == (p.phase(r, o, 0)+i) % 8192
reject(p.layout, 0)
reject(p.layout, 17)
assert p.alignment(p.layout(6), [[256_000_000], None, None, None, [160]*4]) == [1, 0, 1, 1]
assert p.alignment(p.layout(6), [[320_000_000], None, None, None, [256]*4]) == [0, 1, 0, 0]
assert p.alignment(p.layout(7), [[320_000_000], None, None, None, [256]*4]) == [0, 1, 0, 1]

# A deterministic second-write interruption on all four owners builds a
# backlog through sequence 1003. Every other command takes one microsecond.
pairs = 4096
interval = 1_250_000
buf = bytearray(p.HEADER.pack(2, 7, pairs, 1, interval, 4, 8192, 2, 1, 0, 0, 64))
for o in range(4):
    last = 1
    for i in range(pairs):
        due = 1 + (4*i+o)*interval//4
        for k, block in enumerate(((i+64*o) % 8192, p.probe.FLUSH, 16384+i%2, p.probe.FLUSH)):
            a = max(due, last)
            duration = 20_000_000 if k == 2 and 1000 <= i < 1004 else 1000
            last = a+duration
            buf.extend(p.probe.COMMAND.pack(block, a, last, duration, 1))
sample = p.collect(buf, 7, pairs)
assert sample["pair"]["maximum"] == 4*(20_000_000+3000) - 3*interval
assert len(sample["groups"]) == 1 and sample["groups"][0][3] == [4]*4
assert all(c["initial"] == 1000 and c["final"] == 1003 and
           c["gaps"] == [0, 0, 80_000_000, 0] for c in sample["chains"])
reject(p.collect, buf, 6, pairs)
reject(p.collect, buf[:-1], 7, pairs)
for i in [0, 4*8, 11*8, p.HEADER.size, p.HEADER.size+40, len(buf)-40]:
    buf[i] ^= 1
    reject(p.collect, buf, 7, pairs)
    buf[i] ^= 1

for name in ("docker-write-phase", "docker-write-phase-repeat", "docker-write-phase-host"):
    rows = [json.loads(line) for line in (repo/f"docs/results/{name}.jsonl").read_text().splitlines()]
    p.verify(rows, pairs)
    reject(p.verify, rows, 30_000)
    reject(p.verify, rows[:-1], pairs)
    for field in ("interval", "sha256", "start", "groups", "chains"):
        bad = deepcopy(rows)
        bad[0][field] = {"start": -1, "interval": -1, "sha256": rows[1]["sha256"]}.get(field, [])
        if field == "groups":
            bad[0][field] = [[[0, 100, 0, 0, 0], [1, 101, 0, 0, 0], 101, [4]*4, [0]*4]]
        reject(p.verify, bad, pairs)
# Other report dependencies also put tests/ on sys.path.
sys.path.insert(0, str(repo/"ci"))
import phase_timing as timing

runs = timing.series()
details = json.loads((timing.ROOT/"docker-phase-timing.json").read_text())
windows, events, queues, clocks = timing.analyze(runs, details)
assert details["base"] == timing.BASE
assert windows == [(0, 1, 8), (2, 2, 7), (4, 3, 3), (5, 3, 13)]
assert [(i, t) for i, t, _, _ in events] == [(i, t) for _, i, t in windows]
assert [s["guest"] for s in queues] == [25, 2]
assert [b-a for _, _, a, b, _ in clocks] == [33427208, 63905250, 81728917]
assert timing.overlap([[(0, 5)], [(0, 6)], [(0, 7)], [(5, 8)]]) == (0, 0)
for center, peaks, a, b, stats in clocks:
    assert all(inside > outside for inside, outside in peaks)
    assert center-500_000_000 <= a < b <= center+500_000_000
bad = deepcopy(details)
bad["clocks"][0]["rows"][1]["gaps"][0][1] = -1
reject(timing.analyze, runs, bad)
bad = deepcopy(details)
bad["storage"][0]["events"][0]["stats"]["guest"] += 1
reject(timing.analyze, runs, bad)
print("phase controls, command integrity, three readback series and CPU-only timing passed")
