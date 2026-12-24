# SPDX-License-Identifier: BUSL-1.1
"""A selected second can start with busy lanes and span a poller pause."""
import gzip
import hashlib
from pathlib import Path
import struct
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from stream_check import TARGET_NS
from live_capture import ATTEMPT, NS, ROW, Row, count_paused, is_get, percentile, replay, sidecar


def fails(fn, reason):
    try:
        fn()
    except ValueError as e:
        assert reason in str(e), e
    else:
        raise AssertionError(reason)


assert percentile([249999]*99 + [300000]) == 250111
assert percentile([249999]*100) == 249999
assert percentile([]) == 0
assert [j for j in range(40, 60) if not is_get(j, 20, 40)] == [46, 53, 59]

plan = dict(capture_first=2, capture_last=2, seconds=3, rate=20, read_seconds=1, poll_workers=2)
# Two busy sockets, one GET delayed by a slow poll, one by a long
# call and one by checking the lane too late. Two land on the cutoff.
rows = []
for lane in range(20):
    due = NS + lane*NS//20
    previous = due + [300000, 230000][lane] if lane < 2 else due - 500000
    sent = max(due, previous) + (250000 if lane == 4 else 0)
    finish = sent + [100000, 20000, 250000, 500000, 100000][lane] if lane < 5 else sent+40000
    written = sent + 10
    start = written if lane == 3 else finish - 20
    rows.append(Row(20+lane, 1, previous, 0, previous, 0, sent, written, finish, 2,
                    written if start > written else 0, start if start > written else 0,
                    start, finish, due if lane == 4 else sent, sent if lane == 4 else finish))

window = dict(second=2, gets=20, sets=0, late=5, max_ns=500000, blocked_ns=530000, other_ns=250000,
              p99_ns=500000, p999_ns=500000, dispatch_p99_ns=300000, rtt_p99_ns=500000, set_p99_ns=0)
late = dict(dispatch_only=2, combined=1, rtt_only=2, both=0, dispatch_ns=780000,
            rtt_ns=970000, blocked=2, blocked_ns=530000)


def store(records, bounds=None, samples=None):
    data = b"".join(ROW.pack(*r) for r in records)
    if bounds is not None:
        data += struct.pack(f"<{len(bounds)}q", *bounds)
    if samples is not None:
        data += b"".join(ATTEMPT.pack(*s) for s in samples)
    raw.write_bytes(data)
    digest = struct.unpack("<4Q", hashlib.sha256(data).digest())
    return dict(format=3 if samples is not None else 2 if bounds is not None else 1,
                rows=len(records), **{f"sha{i}": v for i, v in enumerate(digest)})


with tempfile.TemporaryDirectory() as d:
    log = Path(d)/"stream.txt"
    raw = sidecar(log)
    receipt = store(rows)

    def read(signature=receipt, w=window, totals=late):
        return replay(log, plan, signature, [w], None, TARGET_NS, totals)

    result, extra = read()
    w = result["windows"][0]
    assert w["late"] == 5 and w["late_without_wait"] == 3
    assert w["after_get"] == w["after_set"] == 1
    assert w["first_late"]["root_slot"] is None and w["worst"]["root_slot"] == 23
    assert w["long_dispatch_after_wait"] == w["long_inside"] == 1 and w["long_rtt"] == 2
    assert extra == [dict(clipped=2, progress_gap=3, late_wait_ns=530000)]
    fails(lambda: read(w=dict(window, p99_ns=499999)), "differs from stream")
    fails(lambda: read(totals=dict(late, blocked=1)), "late GET totals")
    fails(lambda: read(dict(receipt, sha0=0)), "digest")
    archive = Path(str(raw)+".gz")
    archive.write_bytes(gzip.compress(raw.read_bytes()))
    fails(read, "ambiguous")
    raw.unlink()
    assert read() == (result, extra)
    archive.unlink()
    fails(read, "missing")
    # Recompute the digest to test structural validation independently.
    for change, reason in ((dict(slot=21), "schedule"), (dict(previous=0), "schedule"),
                           (dict(get=0), "schedule"), (dict(empty=1), "preparation"),
                           (dict(away_end=rows[0].finish), "poll intervals"),
                           (dict(worker_end=rows[0].finish+1), "poll intervals")):
        fails(lambda: read(store([rows[0]._replace(**change), *rows[1:]])), reason)

    def timed(bounds):
        receipt = store(rows, bounds)
        return replay(log, dict(plan, capture_cpu=1), receipt, [window], None, TARGET_NS, late)[0]

    # An external bracket can exceed the whole gap. Never infer
    # negative off-CPU time. Short intervals must have no samples.
    bounds = [-1]*20
    bounds[2:5] = [260000, 75000, 0]
    assert timed(bounds)["worker_cpu"] == dict(gaps=3, wall_ns=1000000, off_ns=675000)
    fails(lambda: timed(bounds[:-1]), "capture size")
    for i, cpu in [(0, 0), (3, -1), (4, -2)]:
        fails(lambda: timed(bounds[:i]+[cpu]+bounds[i+1:]), "worker CPU bound")
    fails(lambda: read(store(rows, bounds)), "capture size")

    # Transfer brackets sit inside visits. Recompute the digest before
    # structural tests so a bad CPU classification cannot hide behind it.
    samples = [[1, 8, 7, 1, 1, 18, 10, 6, *([0]*8), r.finish-19, r.finish-1, 10, 6, 1, 0] for r in rows]

    def attempts(i=None, value=None):
        changed = [r.copy() for r in samples]
        if i is not None:
            changed[0][i] = value
        receipt = store(rows, bounds, changed)
        return replay(log, dict(plan, capture_cpu=2), receipt, [window], None, TARGET_NS, late)[0]

    detail = attempts()["attempt_cpu"]
    assert detail["groups"]["write"] == dict(calls=20, wall=160, active=140, off=20)
    assert detail["groups"]["read"] == dict(calls=20, wall=360, active=200, off=120)
    assert not detail["uncertain"] and not detail["groups"]["read_retry"]["calls"]
    for i, v in ((0, 2), (1, 11), (3, 3), (5, 17), (8, 1), (16, rows[0].sent),
                 (17, rows[0].finish+1), (18, -1), (18, 11), (19, 5), (20, 0), (20, 4), (21, 3)):
        fails(lambda: attempts(i, v), "attempt")
    receipt = store(rows, bounds, samples)
    raw.write_bytes(raw.read_bytes()[:-1]+b"1")
    fails(lambda: replay(log, dict(plan, capture_cpu=2), receipt, [window], None, TARGET_NS, late), "digest")
    fails(lambda: replay(log, dict(plan, capture_cpu=1), receipt, [window], None, TARGET_NS, late), "size")

# A pause on a different poller or behind an earlier reply must not count.
# A single qualifying interval can end at the exact budget boundary.
data = ROW.pack(*rows[0])
out = [{}]
count_paused(data, out, [[], [(NS, NS+400000)]], 20, 2, TARGET_NS)
assert out[0]["progress_gap"] == 0
count_paused(data, out, [[(NS, NS+400000)], []], 20, 2, TARGET_NS)
assert out[0]["progress_gap"] == 0
