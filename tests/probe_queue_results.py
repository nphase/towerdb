# SPDX-License-Identifier: BUSL-1.1
"""Check queue eligibility, measured slot use and every encrypted trial."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import subprocess
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from probe_expiry import inspect as expiry_capture
from probe_queue import recordings, verify, window
from queue_trial_report import verify as paired, probe_queue_table, backlog_table, publish_table, publish_waits, service_gaps

data = repo/"docs/results"


def rows(name):
    return list(map(json.loads, (data/name).read_text().splitlines()))


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("altered queued probe evidence accepted")


# Rebuild the entire queue at each start. Include a second SET, a GET
# for its key, already issued requests and waits spanning multiple probes.
rng = random.Random(4809)
for i in range(300):
    reads = [(x, x+rng.randrange(35), rng.choice([False]*5+[True]), rng.randrange(3), 0, 0)
             for x in rng.sample(range(1, 90), i % 16)]
    probes = [(x-3, x-1, True, rng.randrange(3), x, x+8) for x in range(10, 90, 12)]
    requests = reads+probes
    depth = rng.randint(2, 8)
    rng.shuffle(requests)
    result = window(requests, depth)
    waiting = advanced = starts = overlap = shared = 0
    for _, _, _, key, begin, end in probes:
        queue = sorted(r for r in requests if r[0] <= begin < r[1])
        for _, issue, write, *_ in queue:
            if not write:
                waiting += 1
                overlap += len(range(begin, min(end, issue)))
        for j, (_, issue, write, other, *_) in enumerate(queue[:depth-1]):
            if write or key == other:
                break
            starts += j == 0
            advanced += 1
            shared += len(range(begin, min(end, issue)))
    assert (result["waiting"], result["prefix"], result["with_get"]) == (waiting, advanced, starts)
    assert (result["overlap_ns"], result["prefix_ns"]) == (overlap, shared)

cloud = rows("gce-probe-queue.jsonl")
assert len(cloud) == 4
for r, recording in zip(cloud, recordings(rotation=True), strict=True):
    verify(r, recording)
    for k in ("prefix", "prefix_ns", "with_get", "checks"):
        bad = deepcopy(r)
        bad["owners"][0][k] += 10**12
        reject(verify, bad, recording)
assert sum(o["prefix"] for r in cloud for o in r["owners"]) == 54645

recording = json.loads((data/"docker-probe-queue-expiry.json").read_text())
params = expiry_capture(recording)
assert params == (563097, 97617957, 96876208, 2945028)
bad = deepcopy(recording)
bad["request"]["version"] += 1
reject(expiry_capture, bad)
bad = deepcopy(recording)
for sample in bad["samples"]:
    sample[1] = sample[0]+12_345_678
reject(expiry_capture, bad)
if len(sys.argv) > 1:
    output = subprocess.check_output([sys.argv[1], "interrupted", *map(str, params)], text=True)
    assert output == (data/"docker-probe-queue-replay.txt").read_text()

receipt = (data/"docker-probe-queue-recovery.txt").read_text().splitlines()
assert receipt == ["format=TOWERR02 generation=6 pages=18 indexed=2", "RECOVERED 1 4",
                   "format=TOWERR02 generation=6 pages=18 indexed=2",
                   "format=TOWERR02 generation=1 pages=0 indexed=0", "RECOVERED 2 4"]
lines = (data/"docker-probe-queue-order.txt").read_text().splitlines()
sequence = [(n, i) for n in (1, 2) for i in range(4)]
for (n, i), line in zip(sequence, lines, strict=True):
    label, owners, engine, policy, *values = line.split()
    enabled = i in (1, 2)
    assert label == "PROBE_QUEUE" and int(owners) == n
    assert engine == ("seastar" if n == 1 and i >= 2 else "native")
    assert policy == ("probes" if enabled else "queued")
    first, safe, done, reads = map(int, values)
    assert reads == enabled and 120_000_000 <= first < safe <= done
    assert safe >= (240_000_000 if enabled else 360_000_000)

trials = rows("docker-probe-queue.jsonl")
repeat = rows("docker-probe-queue-repeat.jsonl")
for series, mode in ((trials, "both"), (repeat, "delay")):
    paired(series, None, False, mode)
    reject(paired, series[::-1], None, False, mode)
    for index in (0, 1):
        bad = deepcopy(series)
        bad[index]["info"]["owners"][0]["ring_queued_probe_reads"] = 10**7
        reject(paired, bad, None, False, mode)
    bad = deepcopy(series)
    bad[1]["origins"]["wait"] += 1
    reject(paired, bad, None, False, mode)
    bad = deepcopy(series)
    bad[0]["windows"][-1]["backlog"] += 1
    reject(paired, bad, None, False, mode)
    table = StringIO()
    with redirect_stdout(table):
        probe_queue_table(series)
    document = (repo/"docs/probe-queue.md").read_text()
    assert table.getvalue().strip() in document
    table = StringIO()
    with redirect_stdout(table):
        backlog_table(series)
    assert table.getvalue().strip() in document
# Each block runs queued, probes, probes, queued. Pair adjacent trials
# to compare p99 and the number of late reads independently.
runs = trials+repeat
pairs = []
for i in range(0, len(runs), 4):
    a, b, c, d = runs[i:i+4]
    pairs.extend(((a, b), (d, c)))
assert len(pairs) == 6
assert all(not ctrl["info"]["queued_probe_gets"] and enabled["info"]["queued_probe_gets"]
           for ctrl, enabled in pairs)
assert sum(b["GET"]["p99_ns"] < a["GET"]["p99_ns"] for a, b in pairs) == 5
assert sum(b["origins"]["late"] < a["origins"]["late"] for a, b in pairs) == 2
assert sum(w["late"] > w["gets"]//100 for r in runs for w in r["windows"]) == 720
for counter, total in (("ring_queued_probe_gets", 117432), ("ring_queued_probe_reads", 110978)):
    assert sum(o[counter] for _, r in pairs for o in r["info"]["owners"]) == total
assert len({r["sha256"]["client"] for r in runs}) == 12
for binary in ("towerd", "latency"):
    assert len({r["sha256"][binary] for r in runs}) == 1
print("Verified owner queue estimates, socket ordering and recovery on 12 scheduled runs")

published = rows("docker-publish-gets.jsonl")
paired(published, None, False, "publish")
for mode, size in (("publish", 8), ("publish-delay", 4)):
    assert len(published[:size]) == size
    reject(paired, published[:size][::-1], None, False, mode)
for index, key, wrong in ((0, "overlap_readers", 1), (1, "overlap_readers", 0),
                          (2, "overlap_publications", 999999), (5, "overlap_publications", 0)):
    bad = deepcopy(published)
    bad[index]["info"]["owners"][0][key] = wrong
    reject(paired, bad, None, False, "publish")
for k in ("client", "towerd", "latency"):
    assert len({r["sha256"][k] for r in published}) == (8 if k == "client" else 1)
assert len({r["origins_sha256"] for r in published}) == 8
document = (repo/"docs/publish-gets.md").read_text()
for report in (publish_table, publish_waits, service_gaps, backlog_table):
    table = StringIO()
    with redirect_stdout(table):
        report(published)
    assert table.getvalue().strip() in document

socket_rows = iter((data/"docker-publish-order.txt").read_text().splitlines())
for n in (1, 2):
    for arm in range(4):
        runtime = "seastar" if n == 1 and arm >= 2 else "native"
        enabled = arm in (1, 2)
        for i in range(4):
            row = next(socket_rows).split()
            assert row[:5] == ["PUBLISH", str(n), runtime, str(arm), str(i)]
            active, advanced, start, ack, other, done = map(int, row[5:])
            assert active == 1 and advanced == int(enabled)
            assert 0 < start < 120_000_000 <= min(ack, other) < max(ack, other) < done
            assert (ack < other) == enabled and other >= start + 120_000_000
    assert next(socket_rows) == f"PUBLISH_RECOVERED {n} 4"
assert not list(socket_rows)
print("Verified 32 ordered SETs, eight reopens and eight mixed publication trials")

socket_rows = iter((data/"docker-probe-early-order.txt").read_text().splitlines())
for n in (1, 2):
    for arm in range(4):
        runtime = "seastar" if n == 1 and arm >= 2 else "native"
        enabled = arm in (1, 2)
        for _ in range(4):
            row = next(socket_rows).split()
            assert row[:4] == ["PROBE_EARLY", str(n), runtime, "probes" if enabled else "queued"]
            prior, other, done, during, started, published, resumed = map(int, row[4:])
            assert 120_000_000 <= prior <= other <= done
            assert during == started == published == enabled and resumed == 0
    assert next(socket_rows) == f"RECOVERED {n} 4"
assert not list(socket_rows)
print("Verified 32 prior reads, dependent pipelines, independent reads and eight reopens")
