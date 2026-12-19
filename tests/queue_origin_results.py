# SPDX-License-Identifier: BUSL-1.1
"""Cross-check queue attribution using explicit per-GET replays from a cold start."""
from copy import deepcopy
from functools import partial
import json
from pathlib import Path
import random
import subprocess
import sys
import tempfile

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from queue_origins import COUNTS, TARGET, inspect, inspect_client, percentile, recordings, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("incorrect queue evidence accepted")


rate = 2000
rng = random.Random(1456)
commands, actual, replay, solo = [], [], [], []
expected, windows = [], []
pending = [[] for _ in range(20)]
for second in range(3):
    window = [dict.fromkeys(COUNTS, 0) | dict(second=second+1, lane=k, peak=[]) for k in range(20)]
    for slot in range(second*rate, (second+1)*rate):
        k, seq = slot%20, slot//20
        due = slot*500000
        write = (k+seq)%20 in (0, 7, 14)
        op = ("REFUSED" if slot == 0 else "SET") if write else "GET"
        history, row = pending[k], window[k]
        row[{"GET": "gets", "SET": "sets", "REFUSED": "refused"}[op]] += 1
        if history and history[-1][5] <= due:
            history.clear()
        ready = history[-1][5] if history else due
        sent = ready + rng.randrange(1, 15000)
        end = sent + rng.choice((1000, 250000, 9000000, 14000000)) if k >= 3 else ready + 250000
        if slot in (0, 1981):
            end = sent + 53000000
        if slot == 2021:  # More expensive follower, after a one-second boundary.
            end = sent + 90000000
        if slot == 2:  # Equal completion and next due is a fresh start.
            end = 10000000 + due
        commands.append(f"CLIENT {k+1} {seq} {op} {due} {sent} {end}\n")
        event = [slot, op[0], due, ready, sent, end]
        if not write:
            # Remove only the observed head. Reschedule each follower
            # from scratch, including when the virtual queue goes idle.
            at = 0
            for _, _, arrival, free, _, finish in history[1:]:
                at = max(at, arrival) + finish-free
            wait, remaining = ready-due, max(0, at-due)
            actual.append(end-due)
            replay.append(remaining+end-ready)
            solo.append(end-ready)
            row["late"] += actual[-1] >= TARGET
            row["replay_late"] += replay[-1] >= TARGET
            row["solo_late"] += solo[-1] >= TARGET
            if history:
                row["blocked"] += 1
                row["wait"] += wait
                row["set_wait"] += wait if history[0][1] == "S" else 0
                row["replay_wait"] += remaining
                if not row["peak"] or wait > row["peak"][4][3]-row["peak"][4][2]:
                    largest = max(history, key=lambda x: x[5]-x[3])
                    row["peak"] = [len(history), remaining, history[0], largest, event]
        history.append(event)
    expected.extend(window)
    w = {k: sum(q[k] for q in window) for k in ("gets", "sets", "refused", "late")}
    windows.append(dict(**w, second=second+1, blocked_ns=sum(q["wait"] for q in window)))
assert expected[21]["peak"][2][0] == 1981 and expected[21]["peak"][3][0] == 2021
expected.append(dict(seconds=3, lanes=20, gets=len(actual),
                     p99_ns=percentile(sorted(actual), 9900),
                     replay_p99_ns=percentile(sorted(replay), 9900),
                     solo_p99_ns=percentile(sorted(solo), 9900)))

with tempfile.TemporaryDirectory() as d:
    path = Path(d)/"origins"
    cmd = [sys.argv[1], str(rate), "3", path]

    def run(lines):
        return subprocess.run(cmd, text=True, input="".join(lines), capture_output=True, timeout=10)

    assert run(commands).returncode == 0
    original = path.read_text()
    assert list(map(json.loads, original.splitlines())) == expected
    check_recording = partial(inspect, refused={0})
    summary = check_recording(path, windows)
    reject(inspect, path, windows)
    assert summary["refused"] == 1
    # Totals alone cannot detect a relabeled queue starter or an event
    # from a different schedule. Keep the aggregate counters unchanged.
    header = f"keys=40 clients=20 rate={rate} seconds=3\n"
    body = "".join("WINDOW " + " ".join(f"{k}={v}" for k, v in w.items()) + "\n" for w in windows)
    tail = f"GET samples={len(actual)} p99_ns={summary['p99_ns']}\n"

    def report(refusals):
        return (header+body+refusals+"\n"+tail).encode()

    for tag in ("REFUSED_SLOT slot=0", "REFUSED_SLOTS s0=1"):
        assert inspect_client(path, report(tag), 20) == summary
    for bad in ("REFUSED_SLOTS", "REFUSED_SLOTS s1=1", "REFUSED_SLOTS s7=1", "REFUSED_SLOTS s0=1 s0=1",
                "REFUSED_SLOT slot=0\nREFUSED_SLOT slot=0"):
        reject(inspect_client, path, report(bad), 20)

    assert run(commands).returncode and path.read_text() == original  # exclusive create
    for bad in (commands[:-1], commands+[commands[0]], commands[1:],
                [commands[0].replace("REFUSED", "GET")], [*commands[:20], "CLIENT 1 1 GET 10000000 10000000 10000001\n"]):
        path.unlink()
        assert run(bad).returncode
        reject(check_recording, path, windows)
    for n, field, changed in ((0, "lane", 1), (21, "wait", 0), (21, "peak", []),
                              (21, "replay_wait", 10**17), (-1, "seconds", 2)):
        broken = deepcopy(expected)
        broken[n][field] = changed
        path.write_text("".join(json.dumps(r)+"\n" for r in broken))
        reject(check_recording, path, windows)
    for field, value in ((1, "G"), (1, "R"), (2, 0), (0, 1961)):
        broken = deepcopy(expected)
        head = broken[21]["peak"][2]
        assert head[0] == 1981 and head[1] == "S"
        head[field] = value
        path.write_text("".join(json.dumps(r)+"\n" for r in broken))
        reject(inspect_client, path, report("REFUSED_SLOT slot=0"), 20)

results = repo/"docs/results/queue-origins.jsonl"
if results.exists():
    pairs = list(zip(map(json.loads, results.read_text().splitlines()), recordings(), strict=True))
    assert len(pairs) == 18
    for result, item in pairs:
        verify(result, item)
    first, source = pairs[0]
    for key in ("wait", "blocked", "gets", "p99_ns", "late"):
        reject(verify, first | {key: first[key]+1}, source)
    reject(verify, first | {"client": pairs[1][0]["client"]}, source)
    reject(verify, first | {"weights": first["weights"] | {"queue": 0}}, source)
    bad = deepcopy(first)
    bad["peak"][2][0] += 1
    reject(verify, bad, source)

# A queued head can straddle older publications, while a grouped writer's
# own callback may begin before its flush was stamped. Charge only overlap.
from queue_writes import overlap
r = [0]*19
r[2], r[5], r[6], r[9], r[10], r[11], r[16] = 2, 10, 100, 120, 200, 220, 30
prior = (1, 95, 49000, "cleaning", None)
own = (115, 199, 50000, "previous", 220)
assert overlap(r, ([prior], [95]), 123) == ("cleaning", True)
assert overlap(r, ([prior], [95]), 124) == ("other", False)
assert overlap(r, ([own], [199]), 150) == ("own", False)
assert overlap(r, ([prior, own], [95, 199]), 210) == ("combined", False)
assert overlap(r, ([(1, 30, 1, "expiry", None)], [30]), 10) == ("other", False)
reject(overlap, r, ([(118, 119, 1, "previous", 220)], [119]), 200)

if results.exists():
    writes, source = pairs[4]
    reject(verify, writes | {"writes": writes["writes"] | {"other": 0}}, source)
    reject(verify, first | {"writes": writes["writes"]}, pairs[0][1])
    assert all(r["writes"]["tight"]*10 > 8*r["wait"] for r, _ in pairs[4:6])
    # The second rotated case has a small nonzero share hidden at two decimal places.
    assert [r["wait"]-r["writes"]["other"] for r, _ in pairs[7:9]] == [0, 142897]
    assert [r["writes"]["tight"] for r, _ in pairs[7:9]] == [0, 142897]

live = repo/"docs/results/docker-queue-origins.jsonl"
if live.exists():
    from queue_trial_report import verify as check_live
    rows = list(map(json.loads, live.read_text().splitlines()))
    check_live(rows)
    rows[0]["origins"]["wait"] += 1
    reject(check_live, rows)
