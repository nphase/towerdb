# SPDX-License-Identifier: BUSL-1.1
"""Keep traffic, outstanding work, full settlement, and restart evidence together."""
from copy import deepcopy
import json
from pathlib import Path
import shutil
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from drain_report import load, tables

records = root / "docs/results/reclaim-reads/drain"
report = (root / "docs/idle-drain.md").read_text()


def checked(series, order, population, seconds):
    rows = load(records / series, order)
    assert [t["trial"] for t in rows] == [f"{i}-{c}" for i, c in enumerate(order, 1)]
    for t in rows:
        assert t["keys"] == population and t["seconds"] == seconds
        assert t["sets"] == 450 * seconds and t["gets"] == 2550 * seconds
        assert t["trial_pct"] == 75 and t["reads_saved"] == 0
        assert 0 < t["settlement"]["stop_ratio"] <= t["controller_write_ratio"]
        assert t["p99_ms"] < .250 or t["late"] > t["gets"] // 100
        assert t["reopen_ns"] > 0 and t["recovery_ns"] > 0
        assert t["settlement"]["confirmed_ms"] - t["settlement"]["observed_ms"] >= 250 - 1e-6
    for table in "\n".join(tables(rows)).split("\n\n"):
        assert table in report, "report disagrees with retained measurements"
    return rows


pilot = checked("pilot", "APD", 16000, 3)
assert {t["settlement"]["stale_pages"] for t in pilot} == {1782}
assert pilot[2]["settlement"]["confirmed_ms"] < pilot[1]["settlement"]["confirmed_ms"]
assert all(t["expired"] == 87 and t["missed"] == 0 for t in pilot)


million = checked("million", "APDDPA", 1000000, 60)
assert all(t["expired"] == 1689 and t["missed"] == t["final_backlog"] == 0
           and t["turnover"] is None and t["settlement"]["changed"] == 27000 for t in million)
assert sum(t["late"] for t in million) == 161
assert max(t["settlement"]["stale_pages"] for t in million) - min(
    t["settlement"]["stale_pages"] for t in million) == 4
for t in million:
    owners = t["by_owner"]
    assert [o["room"] for o in owners] == [4158, 5406, 3372, 192]
    assert all(0 <= o["left"] <= 4 for o in owners)
    assert sum(o["written"] for o in owners) == t["write_bytes"]
    assert sum(o["copied"] for o in owners) == t["settlement"]["relocated"]
    assert sum(o["released"] for o in owners) == t["settlement"]["retired"] - t["settlement"]["relocated"]
for i in (0, 5):
    automatic, paced, drain = million[i:i+3] if i == 0 else million[:2:-1]
    assert .299 < drain["write_bytes"] / automatic["write_bytes"] < .303
    assert .976 < drain["write_bytes"] / paced["write_bytes"] < .978
    assert drain["settlement"]["confirmed_ms"] * 46 < paced["settlement"]["confirmed_ms"]
    assert drain["settlement"]["later_fraction"] > .885
    assert automatic["settlement"]["confirmed_ms"] < 1400
for i, o in enumerate(million[0]["by_owner"]):
    row = f'| {i} | {o["sets"]:,} | {o["room"]:,} | '
    assert row + " | ".join(f'{t["by_owner"][i]["ratio"]:.2f}' for t in million) + " |" in report


def reject(folder):
    try:
        load(folder, "APD")
    except ValueError:
        return
    raise AssertionError("invalid cleanup trial accepted")


with tempfile.TemporaryDirectory() as tmp:
    folder = Path(tmp) / "pilot"
    shutil.copytree(records / "pilot", folder)
    file = folder / "3-D" / "verified.json"
    valid = json.loads(file.read_text())
    for fields, value in [
        (("reclaim_idle_ms",), 0),
        (("settlement", "timeout_s"), 1800),
        (("settlement", "quiet", 0, "ring_cleanup_pending"), 1),
        (("settlement", "stop", 1, "ring_data_pages"), 0),
        (("settlement", "stop_bytes", 1), 0),
        (("pacing", 0, "growth"), valid["cleaner"][0]["commits"] - valid["pacing"][0]["timer"]),
        (("recovery_bytes", 3), 4096),
        (("hashes", 0), "b" * 64),
    ]:
        broken = deepcopy(valid)
        pos = broken
        for key in fields[:-1]:
            pos = pos[key]
        pos[fields[-1]] = value
        file.write_text(json.dumps(broken))
        reject(folder)
