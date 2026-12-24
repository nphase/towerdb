# SPDX-License-Identifier: BUSL-1.1
"""Replay cold-scan and publication evidence for deferred follower probes."""
from collections import Counter
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from follower_report import ARCHIVE, cases, compare, depth_pairs, result, series, table, validate


def reject(call, *args):
    try:
        call(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent group evidence")


def verify(folder, extra_slot):
    results = series(folder, extra_slot)
    assert [r["name"][3:] for r in results] == [r["name"][3:] for r in reversed(results)]
    assert "\n".join(table(results)) in (ARCHIVE.parents[1]/"followers.md").read_text()
    for c, r in zip(cases(extra_slot), results, strict=True):
        if (folder/c.name/"requests.bin.gz").exists():
            assert result(folder, c, raw=True) == r
        assert r["commits"] + r["joined"] == 3600
        assert (r["preparation"] is not None) == c.name.endswith("T")
    return results


rows = verify(ARCHIVE/"policy", False)
assert len(compare(rows)) == 8
assert Counter(r["name"][3:] for r in rows) == {a+b+c: 2 for a in "BC" for b in "SPD" for c in "TU"}
reject(compare, rows[:-1])
reject(compare, [rows[1], *rows[1:]])
reject(compare, [rows[3], *rows[1:]])
depth = verify(ARCHIVE/"depth", True)
assert len(depth_pairs(depth)) == 8
assert sum(r["timely"] for r in rows + depth) == 127058
assert sum(r["late"] for r in rows + depth) == 782933
assert sum(r["missed"] for r in rows + depth) == 120
assert sum(r["cold_bytes"] for r in rows + depth) == 90 * 8192
assert sum(a["P"]["get_ms"] < a["S"]["get_ms"] for a in compare(rows)) == 6
assert sum(a["D"]["get_ms"] < a["P"]["get_ms"] for a in compare(rows)) == 5
assert sum(b["get_ms"] < a["get_ms"] for a, b in depth_pairs(depth)) == 5
traced = [a for a in compare(rows) if a["S"]["preparation"]]
assert len(traced) == 4
assert all(a["P"]["preparation"]["p99_ns"] < a["S"]["preparation"]["p99_ns"] for a in traced)
assert Counter(r["name"][3:] for r in depth) == {a+b+c: 2 for a in "89" for b in "PD" for c in "TU"}
reject(depth_pairs, [depth[1], *depth[1:]])
reject(validate, json.loads((ARCHIVE/"depth/02-9PT/verified.json").read_bytes()), "P", 8)
for key in ("deferred_follower_probes", "group_probe_joins", "cpu", "probe_reads", "group_probe_cached"):
    trial = json.loads((ARCHIVE/"policy/03-BDT/verified.json").read_bytes())
    trial["followers"]["owners"][0][key] += 1000000
    reject(validate, trial, "D")
restarts = [json.loads(line) for line in (ARCHIVE/"runtime.jsonl").read_text().splitlines()]
assert [(r["writer"], r["reader"]) for r in restarts] == [("native", "seastar"), ("seastar", "native")]
for r in restarts:
    assert r["checked"] == 32 and r["overwrites"] == r["async_commits"] + r["joined_sets"] == 256
    assert r["async_commits"] == r["probe_reads"] >= r["deferred_follower_probes"] > 0
    assert r["group_probe_reads"] == r["group_probe_joins"] == r["joined_sets"]
    assert (r["joined_sets"], r["deferred_follower_probes"]) == (128, 120)
print("verified 40 matched replays and native/Seastar process-loss recovery in both directions")
