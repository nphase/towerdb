# SPDX-License-Identifier: BUSL-1.1
"""Cross-check read overlap, completion order and the full paired schedules."""
from copy import deepcopy
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from early_probe_report import concurrent, inspect, phase, recordings, report, verify_cloud

data = repo/"docs/results"


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("altered early probe evidence accepted")


def rows(name):
    return list(map(json.loads, (data/name).read_text().splitlines()))


# Compare the prefix maximum with direct enumeration. Include empty lists,
# nested reads, ties and completions in reverse submission order.
rng = random.Random(932)
for i in range(300):
    reads = [(x, x+rng.randrange(1, 24)) for x in rng.choices(range(30), k=i % 16)]
    probes = [(x, x+rng.randrange(20), rng.randrange(20)) for x in range(50)]
    result = concurrent(reads, probes)
    active = total = 0
    for start, issue, duration in probes:
        left = max((b-start for a, b in reads if a <= start < b), default=0)
        active += left > 0
        total += min(left, issue-start, duration)
    assert (result["active"], result["overlap_ns"]) == (active, total)
reject(concurrent, [], [(2, 1, 1)])

cloud = rows("gce-probe-overlap.jsonl")
assert len(cloud) == 4
for r, recording in zip(cloud, recordings(rotation=True), strict=True):
    verify_cloud(r, recording)
    for k in ("checks", "overlap_ns"):
        bad = deepcopy(r)
        bad["owners"][0][k] += 10**12
        reject(verify_cloud, bad, recording)
assert sum(o["active"] for r in cloud for o in r["owners"]) == 184522

# Each of the 24 observations uses a 250 ms target delay and an earlier GET.
# No production latency expectation is inferred from this artificial delay.
lines = (data/"docker-early-order.txt").read_text().splitlines()
sequence = [(i, e, n) for i in range(4) for e in ("native", "seastar") for n in range(3)]
for history, raw in zip(sequence, lines, strict=True):
    label, arm, engine, n, *values = raw.split()
    assert label == "OVERLAP" and (int(arm), engine, int(n)) == history
    early, sent, prior, ack, new = map(int, values)
    assert early == int(history[0] in (1, 2)) and 0 < sent < prior <= ack+sent
    assert prior >= 250_000_000 and new-ack >= 249_000_000
    assert (250_000_000 <= ack < 300_000_000) if early else (499_000_000 <= ack < 550_000_000)

all_rows = []
for name in ("probes", "delay", "repeat"):
    delay = name == "delay"
    series = rows(f"docker-early-{name}.jsonl")
    all_rows.extend(series)
    report(series, delay=delay)
    assert all(not r["CAPACITY"]["refused"] for r in series)
    reject(report, series[::-1], None, delay)
    bad = deepcopy(series[1])
    bad["info"]["owners"][0]["early_probe_reads"] = 10**7
    reject(inspect, bad)
    if delay:
        for i, row in enumerate(series):
            expected, gap, peak, _ = phase(row)
            assert expected == peak == 29 - 5*i and gap >= 34_000_000
        bad["clock_gaps"][0][0] = -1
        reject(phase, bad)
assert len({r["sha256"]["client"] for r in all_rows}) == len(all_rows) == 12
for binary in ("towerd", "latency"):
    assert len({r["sha256"][binary] for r in all_rows}) == 1
print("Early overwrite controls and three four-minute series verified")
