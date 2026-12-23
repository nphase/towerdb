# SPDX-License-Identifier: BUSL-1.1
"""Split-socket boundary accounting, matched fixtures and independent raw replay."""
from copy import deepcopy
import json
from pathlib import Path
import random
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from rate_report import ARCHIVE, BUDGET, NS, Timeline, receipt, replay, series, validate
from rate_sweep import cases
import recovery_audit


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("expected an invalid trial")


def schedule():
    for rates, n in (([], 24000), ([400, 400], 24000), ([800, 400], 24000), ([0], 100),
                     ([21], 420), ([400], 410), ([400], 0), ([400], 400000)):
        reject(cases, rates, n)
    runs = cases()
    assert [c.name for c in runs[:4]] == ["01-A-400", "02-B-400", "03-B-800", "04-A-800"]
    assert len(runs) == 24 and len(set(c.name for c in runs)) == 24
    assert [c[1:] for c in runs] == [c[1:] for c in reversed(runs)]
    for a, b in zip(runs[::2], runs[1::2]):
        assert a.rate == b.rate and a.seconds == b.seconds and a.seconds * a.rate == 24000
        assert a.combine != b.combine and not (a.no_clean or b.no_clean)
    controls = cases([4000], 24000, True)
    assert all(c.combine for c in controls) and [c.no_clean for c in controls] == [False, True, True, False]


def boundaries():
    t = Timeline(dict(rate=20, seconds=5, clients=2, preload_owners=2))
    t.add(0, 0, 0, True, 0, 0, 0, 0, 0, NS+1, [])
    t.add(1, 0, 1, False, NS//20, NS+1, 2*NS+1, 3*NS+1, 4*NS, 5*NS,
          [("queue", 3*NS+1, 4*NS), ("data", 4*NS, 5*NS)])
    # Arrival exactly at a boundary belongs to the next second. A reply
    # exactly at the deadline is timely for the run but late at 250 µs.
    t.add(20, 1, 1, False, NS, 0, NS, NS, NS, NS+BUDGET, [("data", NS, NS+BUDGET)])
    rows = list(t.windows())
    assert [w["backlog"] for w in rows] == [2, 1, 1, 1, 0]
    assert [w["sets"] for w in rows] == [1, 0, 0, 0, 0]
    assert [w["late"] for w in rows] == [1, 1, 0, 0, 0]
    assert all(w[phase] == 1 for w, phase in zip(rows, ("previous", "dispatch", "window", "exchange")))
    assert t.crossing == {"previous": 1, "data": 1}
    assert t.tail()["ns"] == 5*NS-NS//20 and t.tail()["stages"]["queue"] == NS-1
    assert t.segments()["service"] == dict(p99_ns=NS, late=2)
    row = dict(completed_per_socket=[2, 1], sets_in_window_per_socket=[1, 0], late_gets=2,
               owner_counts=dict(sets_in_window=[1, 0]), deadlines=dict(drain_ns=0))
    t.verify(row)
    reject(t.verify, dict(row, completed_per_socket=[1, 2]))

    t = Timeline(dict(rate=20, seconds=4, clients=1, preload_owners=1))
    t.add(0, 0, 0, True, 0, 0, NS, 2*NS, 3*NS, 4*NS+1, [])
    rows = list(t.windows())
    assert [r["window"] for r in rows] == [1, 0, 0, 0]
    assert [r["exchange"] for r in rows] == [0, 1, 1, 1] and t.completed == [0]


def offline():
    opts = dict(nvme_set="fixture", limit=64)
    def sample(count):
        return dict(bytes_written=[count, 0, 0, 0])

    text = b"".join(f"owner={i} format=TOWERR02 generation=19 pages=80 indexed=15\n".encode() for i in range(4))
    with patch.object(recovery_audit.subprocess, "check_output", return_value=text) as call:
        start = recovery_audit.inspect(opts, lambda: sample(0))
        reject(recovery_audit.inspect, opts, iter((sample(0), sample(4096))).__next__)
        call.return_value = text.replace(b"owner=3", b"owner=2")
        reject(recovery_audit.inspect, opts, lambda: sample(0))
    end = deepcopy(start)
    end[0].update(generation=21, pages=82, indexed=13)
    state = dict(keys=58, pages_written=4, commit_generations=78, expiry_budget=1,
                 ring_start_pct=95, storage_refusals=0, checkpoints=0)
    audit = dict(state=state, start=start, end=end)
    written = [16384, 0, 0, 0]
    counts = dict(expired=[2, 0, 0, 0], persistent=[13, 15, 15, 15])
    recovery_audit.validate(audit, written, counts)
    reject(recovery_audit.validate, audit, written[::-1], counts)
    for field in ("generation", "indexed", "pages"):
        bad = deepcopy(audit)
        bad["start"][0][field] += 1
        reject(recovery_audit.validate, bad, written, counts)
    reject(recovery_audit.validate, dict(audit, state=dict(state, checkpoints=1)), written, counts)


def sampled_backlog():
    # Compare the interval counters with literal sampling, including exact
    # ties, zero-length phases and a drain longer than the whole schedule.
    rng = random.Random(610)
    t = Timeline(dict(rate=20, seconds=10, clients=8, preload_owners=4))
    previous, raw = [0]*8, []
    for i in range(200):
        sock = i % 8
        due = i * NS//20
        prior = previous[sock]
        eligible = max(due, prior) + rng.choice((0, NS//20, NS))
        sent = eligible + rng.choice((0, NS//10, NS))
        finish = sent + rng.choice((BUDGET, NS//20, NS))
        write = i % 7 == 0
        t.add(i, sock, i%4, write, due, prior, eligible, sent, sent, finish, [("data", sent, finish)])
        previous[sock] = finish
        raw.append((due, prior, eligible, sent, finish, write))
    for w in t.windows():
        at = w["second"] * NS
        pending = [r for r in raw if r[0] < at < r[4]]
        assert len(pending) == w["backlog"] and sum(r[-1] for r in pending) == w["sets"]
        assert w["previous"] == sum(at < r[1] for r in pending)
        assert w["dispatch"] == sum(r[1] <= at < r[2] for r in pending)
        assert w["window"] == sum(r[2] <= at < r[3] for r in pending)
        assert w["exchange"] == sum(r[3] <= at for r in pending)


def archived():
    runs = cases()
    rows = series()
    assert sum(r["commands"] for r in rows) == 576000 and sum(r["keys"] for r in rows) == 384000
    controls = cases([4000, 8000], cleaning_control=True)
    checked = series(ARCHIVE/"control", controls)
    assert len(checked) == 8 and all(r["audited"] for r in checked)
    assert sum(r["keys"] for r in checked) == 128000
    assert any(r["recovery_bytes"] for r in checked)
    assert all((r["checkpoints"] == 0) == c.no_clean for r, c in zip(checked, controls))
    for case in (runs[0], runs[11]):
        folder = ARCHIVE/case.name
        plan, row, _ = receipt(folder)
        trial = json.loads((folder/"verified.json").read_text())
        saved = json.loads((folder/"profile.json").read_text())
        assert replay(folder) == saved
        excessive = dict(trial, recovery_bytes=[16384]*4)
        reject(validate, folder, case, plan, row, excessive, saved)
        reject(validate, folder, case._replace(combine=not case.combine), plan, row, trial, saved)
        for k in ("windows", "tail", "segments", "crossing"):
            bad = deepcopy(saved)
            if k == "windows":
                bad[k][0]["dispatch"] += 1
            if k == "tail":
                bad[k]["ns"] += 1
            if k == "segments":
                bad[k]["data"]["late"] = row["late_gets"] + 1
            if k == "crossing":
                bad[k]["window"] = bad[k].get("window", 0)+1
            reject(validate, folder, case, plan, row, trial, bad)


if __name__ == "__main__":
    schedule()
    boundaries()
    sampled_backlog()
    offline()
    archived()
