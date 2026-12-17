# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the deterministic ring sweep and check the two resident comparison orders."""
import csv
from pathlib import Path
import subprocess
import sys

repo = Path(__file__).resolve().parents[1]
results = repo / "docs/results"


def series(name):
    lines = (results / f"ring-churn-{name}.txt").read_text().splitlines()
    rows = []
    for line in lines:
        kind, *items = line.split()
        row = {k: int(v) for k, v in (f.split("=") for f in items)}
        assert row["live"] == 4096 and row["slots"] == 5120
        assert 0 < row["median"] <= row["p99"] <= row["max"] <= 5120
        assert 0 <= row["deleted"] <= 1024
        rows.append(dict(kind=kind, **row))
    assert [(r["kind"], r["turn"]) for r in rows] == [(mode, i)
            for mode in ("delete", "expiry") for i in range(17)]
    return rows


before, after = series("before"), series("counted")
for old, new in zip(before, after):
    for k in ("pages_written", "wraps", "live", "slots"):
        assert old[k] == new[k]
    if new["turn"] == 0:
        assert old == new
    if new["turn"] == 16:
        assert old["median"] == old["slots"] and old["deleted"] == 1024
        assert new["max"] < old["slots"] and new["deleted"] < 1024
    assert new["p99"] <= old["p99"]
replay = subprocess.check_output([sys.argv[1], "--full"], timeout=90, text=True)
assert replay == (results / "ring-churn-counted.txt").read_text()

prior = {}
for order, layouts in (("forward", ["linear", "counted"]), ("reverse", ["counted", "linear"])):
    with (results / f"ring-index-{order}.csv").open() as source:
        rows = list(csv.DictReader(source))
    assert [(r["layout"], r["phase"]) for r in rows] == [
        (l, p) for l in layouts for p in ("uniform", "miss", "hot", "churn")]
    for r in rows:
        key = (r.pop("layout"), r.pop("phase"))
        m = {k: int(v) for k, v in r.items()}
        assert m["keys"] == m["samples"] == 10_000_000 and m["parts"] == m["workers"] == 1
        assert m["slot_bytes"] == 15*m["keys"]
        assert 0 <= m["p50_ns"] <= m["p99_ns"] <= m["p999_ns"] <= m["p9999_ns"]
        probes = m["p50_slots"], m["p99_slots"], m["max_slots"]
        assert 0 < probes[0] <= probes[1] <= probes[2]
        if order == "forward":
            prior[key] = probes
        else:
            assert prior[key] == probes
