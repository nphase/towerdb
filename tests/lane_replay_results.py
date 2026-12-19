# SPDX-License-Identifier: BUSL-1.1
"""Serial-client sensitivity analysis, with a known delayed SET and later reads."""
from copy import deepcopy
from io import StringIO
from contextlib import redirect_stdout
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from lane_replay import Lane, SCENARIOS, report, verify
from read_path_budget import recordings


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("incorrect replay accepted")


# A slow publication occupies one connection for 50 ms. Leave 100 us of
# client and transport time. Later requests arrive every 1.25 ms.
write = [0]*13
write[7] = 49900000
read = [0]*13
read[5] = 50000
lane = Lane()
lane.advance(0, 0, 50000000, True, write)
for j in range(1, 46):
    due = j*1250000
    sent = max(due, 50000000+(j-1)*110000)+10000
    r = dict(zip(SCENARIOS, lane.advance(due, sent, sent+100000, False, read), strict=True))
    assert r["observed"] == (sent+100000-due, sent-due-10000)
    assert r["instant_set"] == r["cap_descriptor"] == (110000, 0)
    saved = max(0, 50000000+(j-1)*60000-due)
    assert r["no_get_io"] == r["no_queue_handoff_get_io"] == (60000+saved, saved)
    assert r["no_queue"] == r["no_handoff"] == r["observed"]
reject(lane.advance, 1, 2, 100000, False, read)
reject(Lane().advance, 0, 0, 1000, False, [100, -1]+[0]*11)
reject(Lane().advance, 0, 0, 49999999, True, [0]*7+[50000000]+[0]*5)

# A fast command does not erase the next request's dispatch overhead.
lane = Lane()
r = lane.advance(100, 110, 1100, False, (1, 2, 4, 8, 0, 16, 0, 0, 0, 32, 64, 128, 256))
assert r[0] == (1000, 0) and r[-1] == (1000-195-4-16, 0)
r = lane.advance(1200, 1220, 1320, False, [0]*13)
assert all(pair == (120, 0) for pair in r)

for name in ("commands", "rotation", "cache"):
    rows = list(map(json.loads, (repo/f"docs/results/gce-{name}-lanes.jsonl").read_text().splitlines()))
    trials = recordings(rotation=name == "rotation", cache=name == "cache")
    for result, item in zip(rows, trials, strict=True):
        verify(result, item)
        for key in ("case", "client_sha256", "trace_sha256"):
            reject(verify, dict(result, **{key: "x"}), item)
        for scenario in SCENARIOS:
            broken = deepcopy(result)
            del broken["scenarios"][scenario]
            reject(verify, broken, item)
        broken = deepcopy(result)
        broken["scenarios"]["cap_descriptor"]["blocked_ns"] -= 1
        reject(verify, broken, item)
        broken = deepcopy(result)
        broken["scenarios"]["observed"]["max_ns"] -= 1
        reject(verify, broken, item)
        broken = deepcopy(result)
        broken["scenarios"]["no_get_io"]["p99_ns"] = -1
        reject(verify, broken, item)
    with redirect_stdout(StringIO()) as table:
        report(rows)
    assert table.getvalue().strip() in (repo/"docs/lane-replay.md").read_text()
