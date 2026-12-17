# SPDX-License-Identifier: BUSL-1.1
"""Cross-check the maximum-record tables and reject inconsistent reports."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from wide_report import report, validate
import queue_trigger
from dense_recovery import COUNT, COLD, LANES, ROUNDS, mixed_commands, payload, reconcile


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid trial accepted")


for suite in ("wide", "wake", "density", "headroom", "pace"):
    path = repo / f"docs/results/docker-{suite}.jsonl"
    rows = list(map(json.loads, path.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(suite, rows)
    assert table.getvalue().strip() in (repo / "docs/wide.md").read_text()
    reject(report, suite, rows[::-1])
    reject(report, suite, rows[:-1])
    for group, key, wrong in (
        ("plan", "key_bytes", 255), ("info", "async_probes", 0), ("info", "poll_us", 10),
        ("info", "reactor_forwarded", 0), ("info", "logical_bytes", 1),
        ("info", "rejected_commands", 1), ("info", "nvme_shard_pages", 1024),
        ("info", "commit_generations", 0), ("info", "pages_written", 0),
        ("info", "storage_refusals", -1), ("CAPACITY", "refused", -1),
        ("GET", "samples", 0), ("SET", "samples", 0), ("LOAD", "drain_ns", 10**15),
        ("DISPATCH", "blocked_ns", -1), ("GET_SUM", "rtt_ns", 1),
    ):
        bad = deepcopy(rows[1])
        bad[group][key] = wrong
        reject(validate, bad)
    for key in ("markers", "checked", "reopened", "client_cpu_ns"):
        bad = deepcopy(rows[1])
        bad[key] = 0
        reject(validate, bad)
    for key in ("keys", "inflight", "probe_reads", "async_commits", "async_gets", "joined_sets",
                "storage_refusals", "forwarded", "pipe_signals"):
        bad = deepcopy(rows[1])
        bad["info"]["owners"][0][key] = 999999
        reject(validate, bad)
    if suite == "pace":
        bad = deepcopy(rows[1])
        bad["info"]["owners"][0]["ring_paced_groups"] = 200000
        reject(validate, bad)
        bad = deepcopy(rows[1])
        bad["info"]["pace_groups"] = 0
        reject(validate, bad)
    if suite == "density":
        for key in ("ring_async_commits", "ring_async_extents", "ring_inline_gets", "ring_async_writes"):
            bad = deepcopy(rows[2])
            bad["info"]["owners"][1][key] = 10**8
            reject(validate, bad)
        bad = deepcopy(rows[0])
        assert bad["CAPACITY"]["refused"] > 0
        bad["status"] = 0
        reject(validate, bad)


# Only an explicitly unresolved slot can advance one final version. A
# refusal cannot expose new bytes, and acknowledged writes cannot roll back.
last = [0, ROUNDS, 3]
unknown = {2}
assert reconcile(last, unknown, 2, payload(2, 3)) == 3
assert reconcile(last, unknown, 2, payload(2, ROUNDS + 1)) == ROUNDS + 1
assert reconcile(last, unknown, 1, payload(1, ROUNDS)) == ROUNDS
for i, invalid in ((0, None), (1, payload(1, ROUNDS - 1)), (1, payload(1, ROUNDS + 1)),
                   (2, payload(2, 2)), (2, payload(2, 4)), (2, payload(1, 3)),
                   (2, payload(2, 3)[:4096] + payload(2, ROUNDS + 1)[4096:])):
    reject(reconcile, last, unknown, i, invalid)

events = (repo / "docs/results/docker-dense-recovery.txt").read_text().splitlines()
layouts = ["banks", "ring"] * 4 + ["ring", "paced", "paced", "ring"]
assert len(events) == len(layouts)
controls = []
paced = []
for index, (event, layout) in enumerate(zip(events, layouts)):
    kind, name, *counts = event.split()
    assert kind == "DENSE" and name == "layout=" + layout
    r = {k: int(v) for k, v in (part.split("=") for part in counts)}
    # In the middle four runs pacing was enabled for every ring. The
    # last four used one binary with the switch and counter exposed.
    if layout != "banks":
        (paced if 4 <= index < 8 or layout == "paced" else controls).append(r)
    assert ("paced" in r) == (index >= 8)
    if "paced" in r:
        assert 0 <= r["paced"] <= r["acked"] - r["joined"]
        assert bool(r["paced"]) == (layout == "paced")
    assert r["acked"] + r["refused"] == COUNT + (COUNT - COLD) * ROUNDS
    assert COUNT <= r["acked"] and 0 < r["joined"] < r["acked"]
    assert 0 <= r["older"] <= min(r["refused"], COUNT - COLD - LANES)
    assert r["final_ack"] in (0, 1) and 0 <= r["survived"] <= r["unresolved"] == LANES - 1
    assert r["verified"] == r["restored"] == COUNT
    assert r["export_writes"] == r["export_unmaps"] == 0

assert len(controls) == len(paced) == 4
assert sum(r["refused"] for r in controls) == 111
assert all(r["refused"] == 0 for r in paced)
doc = (repo / "docs/wide.md").read_text()
for i, r in enumerate((controls[2], paced[2], paced[3], controls[3])):
    label = ("Normal 1", "Paced 1", "Paced 2", "Normal 2")[i]
    assert (f"| {label} | {r['refused']} | {r['joined']:,} | {r['paced']:,} | "
            f"{r['survived']} |") in doc

# For a hot slot, all changing keys accessed by this pipeline belong to its
# lane. Cold slots are immutable after preload. Check the mix across wraps.
reads = 0
for version in range(1, ROUNDS + 1):
    for slot in range(COLD, COUNT):
        ops = list(mixed_commands(slot, version))
        assert ops[:3] == [("GET", slot), ("SET", slot), ("GET", slot)]
        assert all(op == "GET" and 0 <= i < COUNT and (i < COLD or i % LANES == slot % LANES)
                   for op, i in ops[3:])
        reads += len(ops) - 1
assert reads == 162475


doc = (repo / "docs/queue-recovery.md").read_text()
events = (repo / "docs/results/docker-queue-recovery.jsonl").read_text().splitlines()
runtimes = [("native", 4), ("native", 1), ("seastar", 1)]
assert len(events) == 24
totals = [0, 0]
for index, event in enumerate(events):
    r = json.loads(event)
    paced = 6 <= index < 18
    repeat = index // 12 + 1
    engine, owners = runtimes[index % 6 // 2]
    commit = bool(index % 2) != paced
    mode = "commit" if commit else "clean"
    name = f"export-queue-{engine}-{owners}-{mode}" + ("-paced" if paced else "")
    assert r["repeat"] == repeat and r["run"] == name
    assert (r["runtime"], r["owners"], r["layout"]) == (engine, owners, mode)
    assert r["checked"] == reads and 0 < r["resumed"] <= reads - r["before_clean"]
    assert r["before_clean"] >= 0 and bool(r["before_clean"]) == commit
    if paced and repeat == 1 and owners == 1:
        assert r["paced"] is None
    else:
        assert 0 <= r["paced"] <= r["acked"] - r["joined"] and bool(r["paced"]) == paced
    assert r["acked"] + r["refused"] == COUNT + (COUNT - COLD) * ROUNDS
    assert COUNT <= r["acked"] and 0 < r["joined"] < r["acked"]
    assert 0 <= r["older"] <= r["refused"] and r["final_ack"] == 1
    assert 0 <= r["survived"] <= r["unresolved"] == LANES - 1
    assert r["verified"] == r["restored"] == COUNT
    assert r["export_writes"] == r["export_unmaps"] == 0
    if repeat == 2 and owners == 1:
        assert 0 <= r["early"] <= r["extra"] and 0 <= r["limit"] <= r["extra"] // 16
        assert r["limit"] == r["refused"]
        assert (f"| {engine} | {mode} | {'on' if paced else 'off'} | {r['extra']:,} | "
                f"{r['early']:,} | {r['limit']} | {r['refused']} |") in doc
    else:
        assert "limit" not in r
    totals[paced] += r["refused"]
    stops = "—" if r["paced"] is None else str(r["paced"])
    assert (f"| {repeat} | {engine} | {owners} | {mode} | {'on' if paced else 'off'} | "
            f"{stops} | {r['refused']} | {r['resumed']:,} | {r['before_clean']:,} | "
            f"{r['survived']} |") in doc
assert f"**{totals[0]} refusals without pacing and {totals[1]} with pacing**" in doc


source = (repo / "docs/results/docker-queue-trigger.txt").read_text().splitlines()
rows = queue_trigger.parse(source)
with redirect_stdout(StringIO()) as table:
    queue_trigger.report(rows)
assert table.getvalue().strip() in doc
reject(queue_trigger.parse, source[:-1])
reject(queue_trigger.parse, source[1:])
reject(queue_trigger.parse, [source[0], source[1].rsplit(" ", 1)[0], *source[2:]])
reject(queue_trigger.parse, [source[0], source[1] + " pages=4096", *source[2:]])
reject(queue_trigger.parse, [line for line in source if not line.startswith("RESERVE ")])
for key in ("pages", "generations", "relocated", "acked", "checked", "trigger", "restored",
            "before_clean", "refused", "verified", "survived", "unresolved", "export_writes"):
    malformed = source.copy()
    field = f"{key}={rows[0][key]}"
    malformed[1] = malformed[1].replace(" " + field, f" {key}=99999999")
    assert malformed != source
    reject(queue_trigger.parse, malformed)


events = (repo / "docs/results/docker-queued-recovery.jsonl").read_text().splitlines()
assert len(events) == 6
totals = [0, 0]
for index, event in enumerate(events):
    r = json.loads(event)
    engine, owners = runtimes[index // 2]
    paced = index % 2
    assert (r["runtime"], r["owners"], r["layout"], r["pacing"]) == (engine, owners, "queued", paced)
    assert r["run"] == f"export-queue-{engine}-{owners}-queued" + ("-paced" if paced else "")
    assert r["acked"] + r["refused"] == COUNT + (COUNT - COLD) * ROUNDS
    assert COUNT <= r["acked"] and 0 < r["joined"] < r["acked"]
    assert 0 <= r["paced"] <= r["acked"] - r["joined"] and bool(r["paced"]) == bool(paced)
    assert min(r["queued"], r["before_clean"], r["resumed"]) > 0
    assert r["queued"] + r["before_clean"] + r["resumed"] <= r["checked"] == reads
    assert 0 <= r["older"] <= r["refused"] and r["final_ack"] == 1
    assert 0 <= r["survived"] <= r["unresolved"] == LANES - 1
    assert r["verified"] == r["restored"] == COUNT
    assert r["export_writes"] == r["export_unmaps"] == 0
    totals[paced] += r["refused"]
    assert (f"| {engine} | {owners} | {'on' if paced else 'off'} | {r['queued']:,} | "
            f"{r['paced']:,} | {r['refused']} | {r['survived']} |") in doc
assert totals == [46, 0]
