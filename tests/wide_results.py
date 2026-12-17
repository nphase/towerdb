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
from dense_recovery import COUNT, COLD, LANES, ROUNDS, payload, reconcile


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
