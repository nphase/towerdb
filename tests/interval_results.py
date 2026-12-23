# SPDX-License-Identifier: BUSL-1.1
"""Reconcile continuous reads, confirmed publication and post-restart state."""
from copy import deepcopy
import json
from pathlib import Path
import shutil
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from read_interval_report import compare, tables
from live_schedule import Versions
from stream_check import verify

records = root / "docs/results/reclaim-reads/continuous"
report = (root/"docs/read-interval.md").read_text()


def checked(series, order, n, rate):
    half, gap = (6, 4) if n == 16000 else (60, 30)
    rows = compare(records/series, order)
    for t, mode in zip(rows, order, strict=True):
        r = t["read_interval"]
        receipt = json.loads((records/series/t["trial"]/"verified.json").read_text())
        first, reads, resumed = r["phases"]
        assert t["keys"] == n and t["seconds"] == 2*half+gap
        assert t["trial_pct"] == (75 if mode in ("A", "D") else 76)
        assert (mode in ("D", "E")) == ("pacing" in t)
        assert first["sets"] == resumed["sets"] == 3*rate*half//20
        assert first["gets"] == resumed["gets"] == 17*rate*half//20
        assert reads["gets"] == rate*gap and reads["sets"] == 0
        assert t["gets"] == sum(s["gets"] for s in r["phases"])
        assert t["sets"] == sum(s["sets"] for s in r["phases"])
        assert t["late"] == sum(s["late"] for s in r["phases"])
        assert t["missed"] == sum(s["deadlines"]["missed_seconds"] for s in r["phases"])
        assert r["written"] + r["resumed"] == t["write_bytes"]
        assert r["matched"]["gets"] == len(r["indices"])*rate
        assert r["read_commits"] >= r["matched"]["lower_bound"]
        assert 0 < r["first_stable_ns"] < r["confirmed_ns"] < gap*10**9
        live = receipt["recovered"]["live"]
        assert live["commands"] == 2*half*rate and live["rate"] == rate and live["read_seconds"] == gap
        assert receipt["recovered"]["checked"] == n and not any(receipt["recovery_bytes"])
        assert t["expired"] == Versions(n, 2*half*rate).coverage(100)["expired"]
    for table in "\n".join(tables(rows)).split("\n\n"):
        assert table in report, "read interval report differs from retained data"
    return rows


pilot = checked("pilot", "HE", 16000, 3000)
assert [t["read_interval"]["read_commits"] for t in pilot] == [4, 1884]
assert all(t["missed"] == 0 and t["read_interval"]["indices"] == [1] for t in pilot)


def reject(run):
    try:
        run()
    except ValueError:
        return
    raise AssertionError("inconsistent read interval accepted")


with tempfile.TemporaryDirectory() as tmp:
    folder = Path(tmp)/"pilot"
    shutil.copytree(records/"pilot", folder)
    log = folder/"2-E"/"stream.txt"
    valid = log.read_text()
    for old, new in [
        ("read_seconds=4", "read_seconds=3"),
        ("live_format=4", "live_format=2"),
        ("PHASE index=2", "PHASE index=3"),
        ("PHASE index=2 gets=12000", "PHASE index=2 gets=12001"),
        ("last_set_ns=0 ", "last_set_ns=1 "),
        ("WINDOW second=7 gets=3000 sets=0", "WINDOW second=7 gets=2550 sets=450"),
    ]:
        assert old in valid
        log.write_text(valid.replace(old, new, 1))
        reject(lambda: verify(log))
    log.write_text(valid)
    path = folder/"2-E"/"verified.json"
    base = json.loads(path.read_text())
    for keys in [("start_ns",), ("written", 1), ("samples", 0, "sets", 0),
                 ("samples", 0, "start_ns"), ("samples", -1, "owners", 2, "ring_data_pages"),
                 ("samples", -1, "owners", 1, "ring_cleanup_pending"),
                 ("samples", -1, "owners", 2, "publishing"),
                 ("samples", -1, "owners", 1, "ring_async_commits")]:
        broken = deepcopy(base)
        p = broken["read_interval"]
        for key in keys[:-1]:
            p = p[key]
        p[keys[-1]] += 10**10 if keys[-1] == "start_ns" else 1
        path.write_text(json.dumps(broken))
        reject(lambda: compare(folder, "HE"))
    # A read in flight on a quiet owner must not masquerade as an append.
    owner = base["read_interval"]["samples"][-1]["owners"][0]
    owner["inflight"] = 1 - owner["inflight"]
    path.write_text(json.dumps(base))
    compare(folder, "HE")
