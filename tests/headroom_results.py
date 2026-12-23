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
