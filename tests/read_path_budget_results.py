# SPDX-License-Identifier: BUSL-1.1
from contextlib import redirect_stdout
from io import StringIO
from copy import deepcopy
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from read_path_budget import cache_report, recordings, stages, subtract, verify

# No write stages on a GET. Preserve decode, preparation and final send.
spans = (1, 2, 4, 8, 0, 16, 0, 0, 0, 32, 64, 128, 256)
assert subtract(800, 700, spans) == (800, 700, 696, 501, 680, 485, 189)
assert subtract(800, 500, spans)[-1] == -11
assert stages(800, spans) == (4, 195, 16, 40, 256, 796, 605, 601)

rows = list(map(json.loads, (root / "docs/results/gce-read-path.jsonl").read_text().splitlines()))
assert len(rows) == 2


def reject(row, item):
    try:
        verify(row, item)
    except ValueError:
        return
    raise AssertionError("incorrect GET accounting accepted")


rotated = list(map(json.loads, (root / "docs/results/gce-rotation-read-path.jsonl").read_text().splitlines()))
assert len(rotated) == 4
cached = list(map(json.loads, (root / "docs/results/gce-cache-read-path.jsonl").read_text().splitlines()))
assert len(cached) == 4
with redirect_stdout(StringIO()) as table:
    cache_report(cached, recordings(cache=True))
assert table.getvalue().strip() in (root/"docs/resident-reads.md").read_text()
for row, item in zip(cached, recordings(cache=True), strict=True):
    verify(row, item)
    for name in ("queue", "handoff", "work", "data", "send", "scheduled_no_handoff",
                 "scheduled_no_queue", "scheduled_no_queue_handoff"):
        broken = deepcopy(row)
        broken["groups"][0][name]["ns"] += 1
        reject(broken, item)
    broken = deepcopy(row)
    broken["groups"][0]["handoff"]["p99"] = 1
    reject(broken, item)
    if item["row"]["info"]["cache_mib"]:
        assert all(g["data"]["ns"] == 0 for g in row["groups"])
    else:
        assert all(g["data"]["p99"] > 0 for g in row["groups"])
for row, item in zip(rows + rotated, recordings() + recordings(rotation=True), strict=True):
    verify(row, item)
    for field in ("client_sha256", "trace_sha256", "case"):
        reject(dict(row, **{field: ""}), item)
    for name in ("elapsed", "rtt", "no_queue", "no_queue_or_handoff", "no_queue_or_data",
                 "no_queue_handoff_data", "outside"):
        for metric in ("p99", "late", "ns"):
            broken = deepcopy(row)
            broken["groups"][0][name][metric] = -1
            reject(broken, item)
    broken = deepcopy(row)
    broken["groups"][0]["count"] += 1
    reject(broken, item)
