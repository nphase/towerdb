# SPDX-License-Identifier: BUSL-1.1
"""Replay the schedules, owner accounting, controller writes and restart scans."""
from copy import deepcopy
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from feedback_report import ARCHIVE, cases, fields, series, summarize, verify


idle = [json.loads(line) for line in (ARCHIVE/"idle.jsonl").read_text().splitlines()]
assert [(r["runtime"], r["combined"]) for r in idle] == [
    (runtime, combined) for runtime in ("native", "seastar") for combined in (False, True)]
for result in idle:
    # 341 three-page extents fit before the destination wraps.
    assert result["verified"] == 1023 and result["commits"] == 256
    assert result["reads"] == (256 if result["combined"] else 1023)
    assert result["pages"] == 1 + 146 + 1 + 256 + 2 * 1023 * 3 and result["writes"] == 257
    assert result["idle_ms"] == 100 and result["growth"] == result["pressure"] == 0
    assert result["timer"] == 255 and (result["extended"], result["shortened"]) == (85, 170)


for fixture in ("start", "turnover"):
    trials = series(ARCHIVE/fixture, fixture)
    for trial in trials:
        assert bool(trial.get("extended")) == ("feedback" in trial["trial"])
        assert trial["turns"] >= 2 if fixture == "turnover" else trial["turns"] < 1
        assert trial["total"] >= trial["published"] and trial["final_commits"] >= trial["commits"]
    print(fixture, "validated", len(trials), "paired preflights, settled images and cold scans")

case = cases("turnover")[1]
folder = ARCHIVE/"turnover"/case.name
record = json.loads((folder/"verified.json").read_bytes())
with (folder/"stream.txt").open() as log:
    plan = fields(log.readline().split())
stream = verify(folder/"stream.txt", deadlines=True, timing=True)
for field in ("mode", "counter", "occupancy", "writes", "cutoff", "commits", "wrap", "owners", "audit"):
    row = deepcopy(record)
    if field == "mode":
        row["pacing"]["feedback"] = False
    elif field == "counter":
        row["idle_pacing"]["owners"][0]["shortened"] = 10**8
    elif field == "occupancy":
        for name in ("quiet", "verified"):
            row["settlement"][name][0]["ring_data_pages"] += 1
    elif field == "writes":
        row["controller_bytes"][0] += 4096
    elif field == "cutoff":
        row["recovered"]["owner_counts"]["sets_in_window"][1] -= 1
    elif field == "commits":
        row["before"]["checkpoints"] -= 1
    elif field == "wrap":
        for name in ("start", "end"):
            row["audit"][name][0]["pages"] += 3
    elif field == "owners":
        for name in ("start", "end"):
            row["audit"][name][0]["generation"] += 1
            row["audit"][name][1]["generation"] -= 1
    else:
        row["audit"]["end"][1]["generation"] += 1
    try:
        summarize(row, stream, plan, case, "turnover")
    except ValueError:
        continue
    raise AssertionError(f"accepted altered {field}")
