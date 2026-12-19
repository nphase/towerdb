# SPDX-License-Identifier: BUSL-1.1
"""Check cleanup batches against independent media, schedule and restart counters."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reclaim_reads_report import idle, validate
from reclaim_report import owner_slices
from reclaim_width_report import load, tables
from stream_check import verify


def rejects(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("invalid batch comparison accepted")


def trace(retired, written, runs):
    points = " ".join(f"{n} {n}" for n in range(1, 9+runs))
    return f"RECLAIM 0 3 0 {retired} {written} {runs} {points}\nRECLAIM_END 1\n"


assert len(list(owner_slices(trace(21, 21, 3), 1, True, wide=True))) == 1
assert len(list(owner_slices(trace(19, 19, 2), 1, True, wide=True, mixed=True))) == 1
rejects(lambda: list(owner_slices(trace(21, 21, 3), 1, True)))
rejects(lambda: list(owner_slices(trace(21, 21, 3), 1, False, wide=True)))
rejects(lambda: list(owner_slices(trace(21, 21, 1), 1, True, wide=True)))
rejects(lambda: list(owner_slices(trace(21, 21, 4), 1, True, wide=True)))
rejects(lambda: list(owner_slices(trace(24, 21, 2), 1, True, wide=True)))

data = root/"docs/results"
doc = (root/"docs/wide-reclaim.md").read_text()
normal = idle(data/"docker-normal-idle.jsonl", paced=True, paired_reads=True)
wide = idle(data/"docker-wide-idle.jsonl", paced=True, wide=True, paired_reads=True)
for old, new in zip(normal, wide, strict=True):
    assert old["runtime"] == new["runtime"] and old["combined"] == new["combined"]
    assert old["pages"] - new["pages"] == old["commits"] - new["commits"] == 109
    assert old["verified"] == new["verified"] == 1023
    # Cleaner reads, payload writes, one descriptor and two flushes per commit.
    def io_count(r):
        return r["reads"] + r["writes"] + 3*r["commits"]
    assert io_count(old)-io_count(new) == (253 if old["combined"] else 290)
with tempfile.TemporaryDirectory() as d:
    path = Path(d)/"idle.jsonl"
    for field in ("commits", "writes", "wide", "reads", "pages", "timer", "verified"):
        bad = deepcopy(wide)
        bad[1][field] -= 1
        path.write_text("\n".join(map(json.dumps, bad)))
        rejects(lambda: idle(path, paced=True, wide=True, paired_reads=True))

checked = sets = 0
for tag, order, mode in (("pilot", "NW", "cut"), ("joined", "WNNW", "full"), ("minute", "NWWN", "cut")):
    folder = data/"reclaim-reads"/f"width-{tag}"
    rows = load(folder, order, mode)
    assert "\n".join(tables(rows)) in doc
    for label, row in zip(order, rows, strict=True):
        assert row["seconds"] == (3 if tag == "pilot" else 60)
        assert row["p99_ms"] >= .250 and row["trial_pct"] == 75
        assert (row["wide_commits"] > 0) == (label == "W")
        assert ("owner_ns" in row) == (tag != "minute")
        if "owner_ns" in row:
            assert row["owner_ns"] + row["own_ns"] <= row["wait_ns"]
            assert 0 < row["barriers_ns"] <= row["background_ns"]
            assert row["background_ns"] + row["other_ns"] <= row["owner_ns"]
        if tag != "pilot":
            assert row["sets"] == 27000 and row["gets"] == 153000 and row["expired"] == 999
            assert row["settlement"]["repeated"] == 11000 and min(row["settlement"]["wraps"]) >= 1
            assert row["settlement"]["min_foreground_turns"] > 1
        checked += 2 * row["pass"]["checked"]
        sets += row["sets"]
assert checked == 320000 and sets == 218700

trial = data/"reclaim-reads/width-pilot/2-W"
stream = verify(trial/"stream.txt", deadlines=True)
sample = json.loads((trial/"verified.json").read_text())
for field in ("missing", "mode", "too_many", "wrong_owner", "reads", "writes"):
    bad = deepcopy(sample)
    if field == "missing":
        bad.pop("width")
    elif field == "mode":
        bad["width"]["enabled"] = False
    elif field == "too_many":
        bad["width"]["commits"][0] += 1000000
    elif field == "wrong_owner":
        bad["width"]["commits"][1] = 0
    else:
        bad["cleaner"][1][field] = 1000000
    rejects(lambda: validate(bad, stream, False, settled=True, post_cleanup="cut"))
