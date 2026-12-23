# SPDX-License-Identifier: BUSL-1.1
"""Reconcile both probe completion orders and the full pre-submission interval."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
from random import Random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from reclaim_probe_report import REQUEST, measure, read, report, validate, verify
import backlog_budget
import recheck_recovery
import serial_backlog
import pcie_trace
import queue_exposure as exposure
import slow_read_windows


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid trace accepted")


def sample(owner, start, end, submit, forward=False):
    # For remote work the queue starts at dequeue, two ticks after admission.
    origin = (owner+1) % 4 if forward else owner
    handoff = (2, 3, submit+5, submit+6) if forward else (0, 0, 0, 0)
    return REQUEST.pack(1, 0, 2, origin, owner, 1, start-1, submit, submit+1,
                        submit+2, submit+3, submit+4, submit+7, start, end, *handoff)


events = [[("C", (4, 5, 6, 7, 30)), ("E", (31, 32, 33, 34, 35))] for _ in range(4)]
fast = sample(0, 7, 22, 32)
slow = sample(1, 10, 33, 35, True)
control = sample(2, 30, 38, 40)
result = measure(fast+slow+control, events, 1, 50)
assert result["owners"] == [
    dict(probes=1, overlap=1, ready=1, probe_ns=15, shared_ns=15),
    dict(probes=1, overlap=1, ready=0, probe_ns=23, shared_ns=20),
    dict(probes=1, overlap=0, ready=0, probe_ns=8, shared_ns=0),
    dict(probes=0, overlap=0, ready=0, probe_ns=0, shared_ns=0),
]
assert result["submit"]["ns"] == 31+32+39
assert result["submit"]["p99"] == 39 and result["queue"]["ns"] == 5+6+28
reject(measure, fast+fast, events, 1, 50)
reject(measure, sample(0, 10, 13, 20), events, 1, 50)
reject(measure, sample(1, 10, 33, 32), events, 1, 50)
reject(measure, sample(4, 10, 33, 35), events, 1, 50)

# Find matching slices independently by scanning all intervals. Mix
# completion orders, expiry, owner-local and forwarded requests.
rng = Random(82467)
for _ in range(40):
    events, packets, submit_times = [], [], []
    for owner in range(4):
        events.append([])
        for t in range(10, 2010, 100):
            kind = rng.choice("CCE")
            events[-1].append((kind, (t, t+1, t+2, t+3, t+47)))
            start = rng.randint(t+3, t+60)
            end = start+rng.randrange(1, 25)
            submit = max(t+47, end)+1
            packets.append(sample(owner, start, end, submit, rng.randrange(2)))
    rng.shuffle(packets)
    r = measure(b"".join(packets), events, 1, 2100)
    for owner, totals in enumerate(r["owners"]):
        matches = []
        for raw in packets:
            x = REQUEST.unpack(raw)
            if x[4] != owner:
                continue
            a, b = x[13:15]
            submit_times.append(x[7]-(x[16] or x[5]))
            for kind, points in events[owner]:
                if kind == "C" and points[3] <= a < points[4]:
                    matches.append((min(b, points[4])-a, b < points[4]))
        assert totals["overlap"] == len(matches)
        assert totals["ready"] == sum(ready for _, ready in matches)
        assert totals["shared_ns"] == sum(ns for ns, _ in matches)
    assert r["submit"]["ns"] == sum(submit_times)

# The slow SET uses 750 us beyond its allowance, then a 750 us GET
# recovers 500 us. The next GET therefore waits exactly 250 us.
client = b"CLIENT 1 0 SET 0 100 2000000\nCLIENT 1 1 GET 1250000 2000000 2750000\n"
peak = [2, 0, [0, "S", 0, 0, 100, 2000000], [0, "S", 0, 0, 100, 2000000],
        [40, "G", 2500000, 2750000, 2750000, 2900000]]
server = sample(0, 7, 22, 32) + REQUEST.pack(1, 1, 1, 0, 0, 41, 42, 43, 45, 0, 0, 46, 47, *([0]*6))
# Exact lower histogram edge. One GET spends that long after it can
# send, the next spends exactly that long waiting for the first.
floor = serial_backlog.FLOOR
near = (f"CLIENT 1 0 GET 0 0 {floor+1250000}\n"
        f"CLIENT 1 1 GET 1250000 {floor+1250000} {floor+1250010}\n"
        f"CLIENT 2 0 SET 62500 62500 {floor+1312499}\n"
        f"CLIENT 2 1 GET 1312500 {floor+1312499} {floor+1312500}\n").encode()
assert serial_backlog.threshold(near) == dict(gets=3, wait=2*floor-1, total=3,
                                              prior=1, remaining=1, both=0)
busy = serial_backlog.chain(client, server, peak)
assert busy["SET"]["excess"] == 750000 and busy["GET"]["slack"] == 500000
assert busy["GET"]["data"] == 2 and busy["SET"]["probe"] == 15
reject(serial_backlog.chain, client, server + server, peak)
reject(serial_backlog.chain, client[:-37], server, peak)
reject(serial_backlog.chain, client.replace(b"1250000", b"1249999"), server, peak)

# Cap stages separately. Preserve the rest of each request, even when
# owner waiting and I/O both exceed the per-GET target.
spans = [0]*13
spans[2], spans[5] = 1500000, 300000
assert backlog_budget.reductions([1, 0, 1], 2100000, spans) == (
    0, 0, 50000, 50000, 0, 1250000, 250000, 1250000, 1300000, 1800000)
spans[7] = 300000
assert backlog_budget.reductions([1, 0, 2], 2100000, spans) == (
    0, 50000, 0, 0, 1250000, 0, 250000, 1250000, 1250000, 1500000)

results = root/"docs/results"
observations = (results/"docker-reclaim-probes.txt").read_text().splitlines()
assert len(observations) == 8
for i, line in enumerate(observations):
    tag, runtime, enabled, ack, get = line.split()
    assert tag == "RECLAIM_PROBE" and runtime == ("native", "seastar")[i%2]
    assert int(enabled) == (0, 1, 1, 0)[i//2] and 0 < int(ack) < int(get)


items = read(results/"gce-reclaim-probes.jsonl")
details = read(results/"gce-reclaim-probes-timing.jsonl")
chains = read(results/"gce-reclaim-probes-backlog.jsonl")
checks = read(results/"gce-reclaim-probes-recheck.jsonl")
budgets = read(results/"gce-reclaim-probes-budgets.jsonl")
rows = [item["row"] for item in items]
recheck_recovery.validate(rows, checks)
article = (root/"docs/reclaim-probes.md").read_text()
for fn, data in ((report, details), (serial_backlog.report, chains), (backlog_budget.report, budgets)):
    with redirect_stdout(StringIO()) as table:
        fn(items, data)
    assert table.getvalue().strip() in article
    reject(fn, items, data[:-1])
reject(report, items[::-1], details)
reject(backlog_budget.verify, items[1], budgets[0])
for name in ("get_queue", "queue_io", "set_queue"):
    bad = deepcopy(budgets[0])
    bad["scenarios"][name]["elapsed_ns"] -= 1
    reject(backlog_budget.verify, items[0], bad)
assert [sum(c["threshold"][k] for c in chains) for k in ("total", "prior", "remaining")] == [
    397719, 394680, 0]
assert sum(c["solo_late"] for c in chains) == 3170663
assert sum(c["persistent"] for c in checks) == 437712 and sum(c["absent"] for c in checks) == 26288


def read_callbacks(source):
    # Each comparison uses just the first and sixth runs with both
    # options off and timing enabled on the same two hosts.
    control = [source[0], source[5]]
    assert all(item["trace"]["storage"]["seconds"] == 59 for item in control)
    series = [pcie_trace.totals(item["trace"]["storage"]) for item in control]
    return [sum(x[k] for x in series) for k in range(4)]


assert read_callbacks(read(results/"gce-duty.jsonl")) == [2647729, 339401, 1, 0]
assert read_callbacks(items) == [2600888, 791913, 19, 161]

for key, value in (("reclaim_probe_reads", 0), ("reclaim_probe_ready", 10**8)):
    bad = deepcopy(items[1])
    bad["row"]["info"]["owners"][0][key] = value
    reject(verify, bad)
bad = deepcopy(items[0])
bad["row"]["info"]["reclaim_probes"] = 1
reject(verify, bad)
for key in ("overlap", "ready", "probes", "shared_ns"):
    bad = deepcopy(details[1])
    bad["owners"][0][key] = -1
    reject(validate, items[1], bad)
for key in ("queue", "prepare", "submit"):
    bad = deepcopy(details[0])
    bad[key]["ns"] += 1
    reject(validate, items[0], bad)
bad = deepcopy(chains[0])
bad["chain"]["GET"]["slack"] += 1
reject(serial_backlog.validate, items[0], bad)
bad = deepcopy(chains[0])
bad["threshold"]["remaining"] = bad["threshold"]["total"]+1
reject(serial_backlog.validate, items[0], bad)
reject(serial_backlog.validate, items[1], chains[0])
reject(validate, items[1], details[0])
for key in ("slot", "reopened", "persistent", "absent", "scan_ns"):
    bad = deepcopy(checks)
    bad[0][key] = -1
    reject(recheck_recovery.validate, rows, bad)
reject(recheck_recovery.validate, rows, checks[:-1])

# Vary arrival order independently of start and completion order. Compare
# the sweep to a slow one-tick reference, including duplicate SET groups,
# overlapping readers, maintenance boundaries and simultaneous arrivals.
for _ in range(100):
    jobs = []
    for j in range(24):
        start = rng.randrange(100)
        stop = start+rng.randrange(25)
        kind = rng.choice([exposure.EARLIER, exposure.SET, exposure.MAINT])
        jobs.append((start, stop, rng.randrange(start+1), kind))
    jobs.extend([(36, 58, 0, exposure.SET), (42, 58, 1, exposure.SET)])
    timeline = exposure.Intervals(jobs)
    for a, b in [(0, 0), (35, 42), (42, 58), (58, 60), (rng.randrange(75), 110)]:
        reference = [0]*16
        for tick in range(a, b):
            mask = 0
            for start, stop, entered, kind in jobs:
                if start <= tick < stop:
                    mask |= exposure.LATER if kind == exposure.EARLIER and entered > a else kind
            reference[mask] += 1
        assert exposure.partition(a, b, timeline) == reference
        reductions = exposure.discounts(reference)
        assert reductions[0] == 0 and reductions[-1] == b-a
        assert reductions[1] <= reductions[2] <= reductions[5] <= b-a
reject(exposure.partition, 2, 1, timeline)

# Intervals touching a boundary contribute zero. An uncommitted expiry
# attempt can end at staging without a publication.
maintenance = exposure.Maintenance([("C", (0, 1, 3, 4, 10)), ("E", (10, 12, 15, 16, 18)),
                                    ("X", (21, 22, 23, 24, 24)), ("C", (25, 26, 28, 29, 30))])
assert maintenance.measure(1, 10) == [0, 2, 1, 6, 0, 0, 0, 0]
assert maintenance.measure(10, 25) == [0, 0, 0, 0, 3, 4, 2, 2]
assert exposure.phase_costs(maintenance.measure(3, 28)) == (1, 2, 1, 6, 11)
trials = read(results/"gce-reclaim-probes-exposure.jsonl")
with redirect_stdout(StringIO()) as table:
    exposure.report(items, trials)
assert table.getvalue().strip() in article
reject(exposure.report, items, trials[::-1])
reject(exposure.report, items, trials[:-1])
for op in ("GET", "SET"):
    bad = deepcopy(trials[0])
    bad["times"][op][exposure.MAINT] += 1
    bad["times"][op][0] -= 1
    reject(exposure.verify, items[0], bad)
bad = deepcopy(trials[0])
bad["times"]["GET"][exposure.LATER] -= 1
bad["times"]["GET"][exposure.EARLIER] += 1
reject(exposure.verify, items[0], bad)
bad = deepcopy(trials[0])
bad["scenarios"]["any_maintenance"]["blocked_ns"] += 1
reject(exposure.verify, items[0], bad)
bad = deepcopy(trials[0])
bad["observer_sha256"] = trials[1]["observer_sha256"]
reject(exposure.verify, items[0], bad)
bad = deepcopy(trials[0])
bad["phases"]["GET"][0] += 1
bad["phases"]["GET"][1] -= 1
reject(exposure.verify, items[0], bad)

# Two outstanding commands, one long wait. Each operation can have
# multiple plausible issuers, but their intersection is charged once.
windows = slow_read_windows.Windows([(5, 14, 1), (2, 10, 3), (16, 23, 2)])
windows.candidate("G", 1, 11, 4)
windows.candidate("C", 2, 15)
windows.candidate("P", 15, 21)
reject(windows.summary)
windows.candidate("S", 15, 24)
windows.account("GET", 3, 19)
windows.account("SET", 9, 21)
assert windows.summary() == dict(commands=[[8, 3, "CG"], [9, 1, "C"], [7, 2, "S"]], GET=14, SET=10)
windows = read(results/"gce-reclaim-probes-slow-reads.jsonl")
with redirect_stdout(StringIO()) as table:
    slow_read_windows.report(items, windows)
assert table.getvalue().strip() in article
reject(slow_read_windows.report, items, windows[1:])
observed = [w for row in windows for w in row["owners"]]
assert sum(len(w["commands"]) for w in observed) == 291
assert sum(w["GET"]+w["SET"] for w in observed) == 17033381962
assert sum(sum(t) for row in trials for t in row["times"].values()) == 1509511553087
assert sum(t[0] for row in trials for t in row["phases"].values()) == 458991778142
for field, wrong in ((0, 4999999), (1, 0), (2, "GG")):
    bad = deepcopy(windows[0])
    bad["owners"][0]["commands"][0][field] = wrong
    reject(slow_read_windows.verify, items[0], bad)
bad = deepcopy(windows[0])
bad["owners"][0]["commands"].pop()
reject(slow_read_windows.verify, items[0], bad)
reject(slow_read_windows.verify, items[0], windows[1])
