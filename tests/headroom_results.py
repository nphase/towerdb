# SPDX-License-Identifier: BUSL-1.1
"""Check the owner sample, trigger selection and later scheduled traffic."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
from threading import Event
from unittest.mock import Mock

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reclaim_reads_report import ROOM_PCT, cleaning_plan, validate, verify
from cleanup_room import observe, split
from drain_report import load, tables
from capacity_plan import trigger

records = root / "docs/results/reclaim-reads/drain"
pilot = records / "pilot/1-A"
row = json.loads((pilot/"verified.json").read_text())
stream = verify(pilot/"stream.txt", deadlines=True)


def reject(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("invalid headroom sample accepted")


# A changed trigger must not be silently accepted by a 75% comparison
# or by a no-cleanup control. Recompute routing bounds at the new value.
reject(lambda: validate(row, stream, False, settled=True, extra_room=True))
routes = row["load"]["routing"]
limits = cleaning_plan(stream["live"], dict(routes, ring_start_pct=ROOM_PCT), 3000)
assert limits["trigger_pages"] == trigger(row["pages_per_owner"], 76)
assert limits["trigger_pages"] > trigger(row["pages_per_owner"], 75)
reject(lambda: validate(dict(row, trial_pct=76), stream, False, settled=True))


with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp)/"stream.txt"
    ready = Event()
    start = row["settlement"]["initial"]
    info = {f"reactor_{i}_{k}": v for i, owner in enumerate(start)
            for k, v in dict(owner, async_commits=i, joined_sets=1).items()}
    client = Mock()
    client.info.side_effect = lambda: ready.set() or info

    def workload():
        path.write_text("WINDOW second=6 gets=2550\n")
        assert ready.wait(5)
        return "complete"

    result, mid = observe(workload, client, path, 12)
    assert result == "complete" and mid["sets"] == [1, 2, 3, 4] and mid["before_next"]
    assert mid["owners"] == start and client.info.call_count == 1
    path.write_text("".join(f"WINDOW second={i} gets=2550 late={26 if i == 8 else 0} "
                            f"p99_ns={250000 if i == 8 else 123000} backlog={i}\n"
                            for i in range(1, 13)))
    synthetic = dict(stream, seconds=12)
    summary = dict(validate(row, stream, False, settled=True), late=26)
    sample = split(dict(row, midpoint=mid), path, synthetic, summary)
    assert sample["second"] == dict(gets=15300, late=26, missed=1, worst_ns=250000, peak=12)
    assert sample["first"]["late"] == 0 and sample["later"] == summary["write_bytes"]
    for k, value in [("second", 5), ("elapsed_ns", 0), ("sets", [0, 0, 1000000, 0]),
                     ("before_next", 1), ("owners", mid["owners"][:3])]:
        bad = dict(mid, **{k: value})
        reject(lambda: split(dict(row, midpoint=bad), path, synthetic, summary))
    for k in ("pages_written", "ring_relocated_pages", "ring_data_pages"):
        bad = deepcopy(mid)
        bad["owners"][0][k] += 10**8
        reject(lambda: split(dict(row, midpoint=bad), path, synthetic, summary))


# These measurements are independent of the overloaded local runs.
report = (root / "docs/cleanup-room.md").read_text()


def recorded(folder, order, count, seconds, expired):
    rows = load(records / folder, order)
    for t, mode in zip(rows, order, strict=True):
        assert t["trial_pct"] == (76 if mode in ("H", "E") else 75)
        assert ("pacing" in t) == (mode == "E")
        assert t["seconds"] == seconds and t["keys"] == count and t["expired"] == expired
        assert t["sets"] == 450*seconds and t["gets"] == 2550*seconds
        mid = t["halves"]
        assert mid["before_next"] and mid["cleaning_owners"] == 4
        assert abs(mid["observed_sets"] - t["sets"]//2) < 100
        assert mid["first"]["late"] + mid["second"]["late"] == t["late"]
        assert mid["first"]["missed"] + mid["second"]["missed"] == t["missed"]
        assert mid["first"]["gets"] == mid["second"]["gets"] == t["gets"]//2
        assert mid["copied"] + mid["later_copied"] == t["settlement"]["relocated"]
        assert mid["written"] + mid["later"] == t["write_bytes"]
        assert all(0 <= o["left"] <= 12 for o in t["by_owner"])
    for table in "\n".join(tables(rows)).split("\n\n"):
        assert table in report, "headroom results out of date"
    return rows


a, h = recorded("room-pilot", "AH", 16000, 12, 339)
assert a["missed"] == h["missed"] == 0
assert h["settlement"]["stale_pages"] - a["settlement"]["stale_pages"] == 658
assert .704 < h["write_bytes"]/a["write_bytes"] < .705
assert .784 < h["halves"]["later"]/a["halves"]["later"] < .785


# Compare within each restored-image pair, reversing order in the second.
room = recorded("room", "AHHA", 1000000, 120, 3375)
assert sum(t["late"] for t in room) == 266
for a, h in (room[:2], room[:1:-1]):
    assert a["missed"] == h["missed"] == 0 and a["p99_ms"] < h["p99_ms"] < .25
    assert h["set_p99_ms"] < .265 < .45 < a["set_p99_ms"]
    assert .223 < h["write_bytes"]/a["write_bytes"] < .225
    assert .30 < h["halves"]["later"]/a["halves"]["later"] < .302
    assert h["bounds"]["trigger_pages"] - a["bounds"]["trigger_pages"] == 10044
    assert a["by_owner"][3]["room"] == 192 and h["by_owner"][3]["room"] == 10236
    for trial, low, high in [(a, 106.8, 107.5), (h, 31.1, 31.2)]:
        settled = trial["settlement"]
        assert settled["new_pages"] == 165374 and settled["changed"] == 54000
        assert low < settled["relocated"]/(settled["retired"] - settled["relocated"]) < high


combined = recorded("room-drain", "HEEH", 1000000, 120, 3375)
assert sum(t["late"] for t in combined) == 244
assert {t["settlement"]["stale_pages"] for t in combined} == {63423}
for control, paced in (combined[:2], combined[:1:-1]):
    assert control["missed"] == paced["missed"] == 0
    assert paced["p99_ms"] < control["p99_ms"] < .25
    assert paced["set_p99_ms"] < control["set_p99_ms"]
    assert control["write_bytes"] == 16439418880 and paced["write_bytes"] == 10229170176
    assert .898 < paced["halves"]["later"] / control["halves"]["later"] < .900
    assert control["settlement"]["new_pages"] == 165374
    assert paced["settlement"]["new_pages"] == 165375
    assert paced["excess"] == 96402 and control["excess"] == 0
    assert .763 < paced["settlement"]["later_fraction"] < .764
    assert 10000 < paced["settlement"]["confirmed_ms"] < 10210

# Only aggregate same-guest million-key series. Exclude short pilots,
# turnover, overloaded local runs and the earlier instrumented experiments.
all_runs = load(records / "million", "APDDPA") + room + combined
assert len(all_runs) == 14 and all(t["keys"] == 1000000 for t in all_runs)
assert sum(t["seconds"] for t in all_runs) == 1320 and not any(t["missed"] for t in all_runs)
assert sum(t["gets"] for t in all_runs) == 3366000
assert sum(t["sets"] for t in all_runs) == 594000
assert sum(t["late"] for t in all_runs) == 671
