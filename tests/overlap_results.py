# SPDX-License-Identifier: BUSL-1.1
"""Check that publication counts match reads outstanding when each group starts."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from follower_report import ARCHIVE, validate
from overlap_report import intersect, measure, overlap_cases, pairs, series, table


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent evidence")


# A completed read does not count. A new one after submission never
# extends a prior read. Count two simultaneous reads once per group.
reads = [(2, 11), (7, 40), (3, 6), (4, 9)]
assert intersect(reads, [(6, 9, 11)]) == (1, 2, 1, 0, 5)
assert intersect(reads, [(6, 11, 15)]) == (1, 2, 0, 0, 5)
assert intersect(reads, [(6, 7, 9)]) == (1, 2, 1, 1, 5)
assert intersect(reads, [(40, 41, 42)]) == (0,)*5
reject(intersect, [(2, 1)], [])
reject(intersect, reads, [(7, 6, 8)])
folder = ARCHIVE/"overlap"
rows = series(folder)
for case, row in zip(overlap_cases(), rows, strict=True):
    if case.recording == "sockets" and (case.followers == "O" or case.name == "01-BDT"):
        assert measure(folder, case, raw=True) == row
assert "\n".join(table(rows)) in (ARCHIVE.parents[1]/"publication-gate.md").read_text()
reject(pairs, rows[::-1])
reject(pairs, [dict(rows[0], digest="other"), *rows[1:]])
for field in ("overlap_publications", "overlap_readers", "overlap_unchecked",
              "overlap_conflicts", "overlap_checked_prefix"):
    trial = json.loads((folder/"02-BOT/verified.json").read_bytes())
    trial["followers"]["owners"][0][field] = 10000
    reject(validate, trial, "O")
assert sum(b["get_ms"] < a["get_ms"] for a, b in pairs(rows)) == 3
assert sum(r["timely"] for r in rows) == 56492 and sum(r["missed"] for r in rows) == 48
assert sum(r["cold_bytes"] for r in rows) == 51*8192
enabled = [b for a, b in pairs(rows)]
assert [sum(r[k] for r in enabled) for k in ("probe_reads", "overlap_publications", "overlap_readers",
        "overlap_unchecked", "overlap_checked_prefix", "overlap_conflicts")] == [17663, 3274, 4699, 13, 13, 0]
traced = [r for r in enabled if r["tail"]]
assert sum(r["overlap_publications"] for r in traced) == 1667
assert [sum(col) for col in zip(*(r["tail"] for r in traced), strict=True)] == [122, 0, 275587390]

for name in ("gate.txt", "gate-async.txt"):
    recording = (ARCHIVE/name).read_text()
    assert recording.count("Reactor stalled") == (name == "gate.txt")
    *waves, final = [line for line in recording.splitlines() if line.startswith("GATE")]
    assert final == "GATE_RECOVERED 2 4" and len(waves) == 16
    for i, line in enumerate(waves):
        assert line.startswith("GATE ")
        data = json.loads(line[5:])
        n = (2, 3, 3, 2)[i % 4]
        assert data["seastar"] == (i >= 8) and data["writers"] == n
        assert data["probe_reads"] == data["async_commits"] == n-1
        assert data["group_probe_joins"] == data["gets_during_probe"] == 1
        assert data["overlap_publications"] == data["overlap_readers"] == 3-n
        assert data["overlap_unchecked"] == data["overlap_checked_prefix"] == n-2
        assert data["deferred_follower_probes"] == n-2 and not data["overlap_conflicts"]
print("matched GET intervals with publications, plus 32 native and Seastar decisions")
