# SPDX-License-Identifier: BUSL-1.1
"""Verify the complete matched slot comparison, including cross-owner totals."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from remote_slots import following_gets, pairs, report, replay_routes, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent two-host evidence")


rows = list(map(json.loads, (repo/"docs/results/gce-reply-slots.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as out:
    report(rows)
article = (repo/"docs/remote-reply-slots.md").read_text()
for part in out.getvalue().strip().split("\n\n"):
    assert part in article
assert [(a["cache_trial"], b["cache_trial"]) for a, b in pairs(rows)] == [(1,4), (7,6), (3,2), (5,8)]
reject(pairs, rows[1:])
reject(pairs, rows[::-1])
for field, value in (("reopened_cache_mib", 512), ("reopened_reply_slots", 1),
                     ("checked", 57999), ("digest", "other")):
    reject(pairs, [dict(rows[0], **{field: value}), *rows[1:]])
for field, value in (("early_replies", 1), ("reuse_replies", 1), ("reply_slots", 0),
                     ("cache_mib", 0), ("scratch_slot", 114)):
    changed = deepcopy(rows)
    changed[1]["info"][field] = value
    reject(pairs, changed)

# Preserve global totals when shifting activity between two owners.
changed = deepcopy(rows[1])
a, b = changed["info"]["owners"][:2]
a["reply_slots"] += 1
b["reply_slots"] -= 1
reject(verify, changed)
changed = deepcopy(rows[1])
a, b = changed["info"]["owners"][:2]
a["forwarded"] += 1
b["forwarded"] -= 1
reject(replay_routes, changed)
reject(pairs, [rows[0], changed, *rows[2:]])

# The longest SET guarantees a following GET only when its due time
# precedes the end of the schedule, even allowing for the drain.
assert following_gets(rows[1]) == (141, 108, 14_549_284_092)
assert sum(w["max_ns"] >= 47_185_920 for r in rows for w in r["windows"]) == 1
assert rows[1]["windows"][37]["max_ns"] == 205_865_247
changed = deepcopy(rows[1])
changed["LOAD"]["drain_ns"] = changed["SET"]["max_ns"] - 1_250_000
assert following_gets(changed) == (0, 0, 0)
changed["LOAD"]["drain_ns"] -= 1
assert following_gets(changed) == (1, 1, 205_686_412)
changed["GET"]["max_ns"] = 205_686_411
reject(following_gets, changed)
changed = deepcopy(rows[1])
changed["DISPATCH"]["blocked_ns"] = 14_549_284_091
reject(following_gets, changed)
