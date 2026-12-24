# SPDX-License-Identifier: BUSL-1.1
"""Reject unaccounted commands, stale versions and owner attribution errors."""
from contextlib import redirect_stdout
from io import BytesIO, StringIO
import hashlib
import json
from pathlib import Path
import sys
from types import SimpleNamespace

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from control_report import report as control_report
from cycle_ledger import _accepted, replay, socket_counts, write_volume
from cycle_report import comparison, report, validate, verify_drives, wire_order
from cycle_trace import live_report, report as trace_report, verify
import admission_report
import wire_hosts
import pcie_commands
import pcie_queue
import blocked_queue
import maintenance_report
import pcie_restore
import pcie_tail
import pcie_space
import pcie_trace
import burst_report
import owner_watch
import target_watch
from pulse_report import MINUTE, SECOND, analyze, backlog_floor, control_phase, intersect, overlaps, verify_watch
from proxy_clock import frames, intervals, verify_clock
from wire_report import report as wire_report, verify as wire_verify, verify_gaps, verify_proxy


def reject(fn, data):
    try:
        fn(data)
    except ValueError:
        return
    raise AssertionError("incorrect record accepted")


def check_kernels():
    wire_hosts.private_endpoint("10.0.1.2", "handoff")
    wire_hosts.private_endpoint("10.0.1.2", "pcie")
    wire_hosts.private_endpoint("172.29.2.1", "pcie-space")
    wire_hosts.private_endpoint("172.29.2.1", "pcie-sockets")
    for host in ("127.0.0.1", "192.0.2.1", "0.0.0.0", "172.32.0.1", "no-host"):
        reject(lambda ip: wire_hosts.private_endpoint(ip, "turnover"), host)
    reject(lambda mode: wire_hosts.private_endpoint("172.31.0.1", mode), "ownerwatch")
    # Model two boot IDs with one per-schedule salt. A client on the same
    # kernel must never receive the READY signal for its scheduled workload.
    from unittest.mock import patch
    salt = bytes(range(32))
    sent = []
    link = SimpleNamespace(sendall=sent.append)
    with patch.object(Path, "read_text", return_value="1"*32):
        wire_hosts.announce(link, BytesIO(b"READY\n"), salt)
        packet = sent.pop()
        assert len(packet) == 64 and packet.startswith(salt)
        for data in (packet, packet[:-1]):
            reject(lambda data: wire_hosts.preflight(link, BytesIO(data)), data)
            assert not sent
    with patch.object(Path, "read_text", return_value="2"*32):
        pair = wire_hosts.preflight(link, BytesIO(packet))
        assert sent == [b"READY\n"] and pair["client"] != pair["server"]
    original = {"kernels": pair}
    wire_hosts.same_pair([original, original], required=True)
    for rows in ([], [{}], [original, {}], [original, {"kernels": dict(pair, server=pair["client"])}],
                 [{"kernels": dict(pair, client="bad")}],
                 [{"kernels": dict(pair, client=pair["server"])}],
                 [original, {"kernels": dict(pair, client="0"*64)}]):
        reject(lambda rows: wire_hosts.same_pair(rows, required=True), rows)


check_kernels()


def check_space():
    from cycle_report import space_arm
    from itertools import accumulate
    arms = [space_arm(case) for case in wire_order("pcie-space")]
    assert [a["slot"] for a in arms] == list(range(9, 17))
    assert [a["trace"] for a in arms] == [False]*2 + [True]*4 + [False]*2
    assert [a["pages"]//256 for a in arms] == [512, 2048, 2048, 512, 512, 2048, 2048, 512]
    assert pcie_space.occupancy(60) == ((28871, 29539, 28992, 28614), (103515, 105432, 102599, 101564))
    assert pcie_space.threshold(32768) == 30468 and pcie_space.threshold(131072) == 121891
    sockets = [space_arm(case) for case in wire_order("pcie-sockets")]
    assert [a["slot"] for a in sockets] == list(range(17, 25))
    assert [a["clients"] for a in sockets] == [20, 60, 60, 20, 20, 60, 60, 20]
    assert [a["pages"]//256 for a in sockets] == [512, 512, 2048, 2048, 2048, 2048, 512, 512]
    assert all(a["region"].startswith("split-") and not a["trace"] for a in sockets)
    minute, = wire_order("pcie-minute")
    assert space_arm(minute) == dict(region="minute-1", slot=25, pages=131072, trace=True, clients=20)
    wire_hosts.private_endpoint("10.0.1.2", "pcie-minute")
    trials = [space_arm(case) for case in wire_order("pcie-maintenance")]
    assert [t["slot"] for t in trials] == list(range(26, 34))
    assert [t["region"] for t in trials] == [f"maint-{i}" for i in range(1, 9)]
    assert [t["pace"] for t in trials] == [False]*2 + [True]*4 + [False]*2
    assert [t["trace"] for t in trials] == [True, False, False, True]*2
    for i, case in enumerate(wire_order("pcie-maintenance"), start=1):
        row = dict(case=case, info=dict(scratch_slot=i+25))
        assert pcie_restore.selection(row) == f"maint-{i}"
        reject(pcie_restore.selection, dict(row, info=dict(scratch_slot=i)))
        reject(pcie_restore.selection, dict(row, case=wire_order("pcie-space")[i-1]))
    writes = [space_arm(case) for case in wire_order("pcie-commands")]
    assert [t["slot"] for t in writes] == list(range(34, 38))
    assert [t["region"] for t in writes] == [f"write-{i}" for i in range(1, 5)]
    assert [t["trace"] for t in writes] == [True, False, False, True]
    assert all(not t["pace"] for t in writes)
    rotation = [space_arm(case) for case in wire_order("pcie-rotation")]
    assert [t["slot"] for t in rotation] == list(range(54, 62))
    assert [t["region"] for t in rotation] == [f"rotate-{i}" for i in range(1, 9)]
    assert [t["rotation"] for t in rotation] == [2, 512, 512, 2, 512, 2, 2, 512]
    assert [t["trace"] for t in rotation] == [True, True, False, False]*2
    assert all(not t["pace"] and t["pages"] == 131072 and t["clients"] == 20 for t in rotation)
    cache = [space_arm(case) for case in wire_order("pcie-cache")]
    assert [t["slot"] for t in cache] == list(range(62, 70))
    assert [t["region"] for t in cache] == [f"cache-{i}" for i in range(1, 9)]
    assert [t["cache"] for t in cache] == [0, 128, 128, 0, 128, 0, 0, 128]
    assert [t["trace"] for t in cache] == [True, True, False, False]*2
    assert all(t["rotation"] == 512 and t["clients"] == 20 and not t["pace"] for t in cache)
    wire_hosts.private_endpoint("10.0.1.2", "pcie-cache")
    ahead = [space_arm(case) for case in wire_order("pcie-ahead")]
    assert [t["slot"] for t in ahead] == list(range(98, 106))
    assert [t["region"] for t in ahead] == [f"ahead-{i}" for i in range(1, 9)]
    assert [t["ahead"] for t in ahead] == [0, 1, 1, 0, 1, 0, 0, 1]
    assert [t["trace"] for t in ahead] == [True, True, False, False]*2
    assert all(t["rotation"] == 512 and t["clients"] == 20 and not t["pace"] and not t["duty"]
               for t in ahead)
    wire_hosts.private_endpoint("10.0.1.2", "pcie-ahead")
    source = [space_arm(case) for case in wire_order("pcie-source")]
    assert [t["slot"] for t in source] == list(range(106, 114))
    assert [t["region"] for t in source] == [f"source-{i}" for i in range(1, 9)]
    assert [t["source"] for t in source] == [0, 1, 1, 0, 1, 0, 0, 1]
    assert [t["trace"] for t in source] == [True, True, False, False]*2
    assert all(t["rotation"] == 512 and t["clients"] == 20 and not t["pace"] and not t["duty"]
               and "ahead" not in t for t in source)
    wire_hosts.private_endpoint("10.0.1.2", "pcie-source")
    slots = [space_arm(case) for case in wire_order("pcie-slots")]
    assert [t["slot"] for t in slots] == list(range(114, 122))
    assert [t["region"] for t in slots] == [f"replies-{i}" for i in range(1, 9)]
    assert all(t["clients"] == 20 and not t["trace"] and t["rotation"] == 512 for t in slots)
    assert [t["reply_slots"] for t in slots if not t["cache"]] == [0, 1, 1, 0]
    assert [t["reply_slots"] for t in slots if t["cache"] == 128] == [1, 0, 0, 1]
    wire_hosts.private_endpoint("10.0.1.2", "pcie-slots")
    duty = [space_arm(case) for case in wire_order("pcie-duty")]
    assert [t["slot"] for t in duty] == list(range(90, 98))
    assert [t["region"] for t in duty] == [f"duty-{i}" for i in range(1, 9)]
    assert [t["duty"] for t in duty] == [0, 33, 33, 0, 33, 0, 0, 33]
    assert [t["trace"] for t in duty] == [True, True, False, False]*2
    assert all(t["rotation"] == 512 and t["clients"] == 20 and not t["pace"] for t in duty)
    wire_hosts.private_endpoint("10.0.1.2", "pcie-duty")
    partial = [space_arm(case) for case in wire_order("pcie-partial")]
    assert [t["slot"] for t in partial] == list(range(70, 74))
    assert [t["region"] for t in partial] == [f"partial-{i}" for i in range(1, 5)]
    assert [t["cache"] for t in partial] == [64, 124, 124, 64]
    assert all(t["rotation"] == 512 and t["clients"] == 20 and not (t["trace"] or t["pace"])
               for t in partial)
    wire_hosts.private_endpoint("10.0.1.2", "pcie-partial")
    # The summary reader must leave binary-paired CLIENT rows for the
    # recording analyzer. The same lines are invalid in an untraced run.
    import tempfile
    from fill_report import read as read_summary
    with tempfile.TemporaryDirectory() as folder:
        for case in (wire_order("pcie-rotation") + wire_order("pcie-cache") +
                     wire_order("pcie-partial") + wire_order("pcie-duty") + wire_order("pcie-ahead") +
                     wire_order("pcie-source") + wire_order("pcie-slots")):
            path = Path(folder) / case
            path.mkdir()
            (path/"result").write_text(json.dumps(dict(case=case)))
            (path/"client").write_text("GET samples=1\nCLIENT 1 0 GET 0 1 2\n")
            if space_arm(case)["trace"]:
                assert read_summary(path) == dict(case=case, GET=dict(samples=1))
            else:
                reject(read_summary, path)
    wire_hosts.private_endpoint("10.0.1.2", "pcie-rotation")
    wire_hosts.private_endpoint("10.0.1.2", "pcie-commands")
    wire_hosts.private_endpoint("10.0.1.2", "pcie-maintenance")
    reject(space_arm, wire_order("pcie")[0])
    # A previous SET can delay multiple future GETs on the same connection.
    arrivals = [0, 100, 300, 400, 500]
    sums = list(accumulate(arrivals, initial=0))
    for due in range(0, 601, 100):
        for sent in range(due, 700, 50):
            for finish in range(sent, 800, 50):
                expected = sum(max(0, finish-max(sent, t)) for t in arrivals if t > due)
                assert pcie_trace.later_wait(arrivals, sums, due, sent, finish) == expected
    # Exhaust every legal alignment of a small server span in a client
    # exchange. Include GETs already backlogged when that exchange starts.
    times = [1, 3, 5, 6, 9, 14, 17]
    sums = list(accumulate(times, initial=0))
    for due in range(4):
        for length in range(12):
            for start in range(length+1):
                for size in range(length-start+1):
                    bounds = blocked_queue.overlap(times, sums, due, 3, 15, length, start, size)
                    actual = [sum(t <= k and t > due for t in times for k in range(i+start, i+start+size))
                              for i in range(3, 16-length)]
                    assert bounds == (min(actual), max(actual))
    sample = [1, 0, 2, 0, 1, 110, 125, 141, 160, 170, 192, 230, 240, 126, 130, 113, 118, 231, 234]
    active = [(117, 118), (119, 122), (125, 150)]
    maintenance = [(114, 117, 0), (118, 119, 1), (122, 129, 4)]
    segments = list(blocked_queue.split(sample, (active, [118, 122, 150], maintenance, [117, 119, 129])))
    assert segments[:4] == [("handoff", 110, 118), ("foreground", 119, 122),
                            ("cleaning", 118, 119), ("expiry", 122, 125)]
    assert sum(b-a for _, a, b in segments) == sample[11]-sample[5]
    assert pcie_trace.durations(sample) == (3, 5, 7, 12, 4, 19, 10, 22, 38, 0, 1, 3, 6)
    for i, bad in [(2, 1), (4, 0), (8, 171), (9, 159), (13, 135), (15, 120)]:
        reject(pcie_trace.durations, sample[:i] + [bad] + sample[i+1:])


check_space()


def series(name):
    return list(map(json.loads, (repo / f"docs/results/docker-{name}.jsonl").read_text().splitlines()))


for suite, fn in (("trace", trace_report), ("compare", lambda rows: trace_report(rows, True)),
                  ("live", live_report)):
    group = series("cycle-" + suite)
    with redirect_stdout(StringIO()) as table:
        fn(group)
    assert table.getvalue().strip() in (repo / "docs/backlog.md").read_text()
    reject(fn, group[:-1])

# Removed SETs must not count as accepted client payload. The raw page
# counter includes record rounding, publications and copied extents.
refused = series("cycle-live")[0]
assert refused["CAPACITY"]["refused"] == 924
assert write_volume(refused) == (95551248, 42243)
# A failed attempt changes the version history. Never populate the
# all-accepted plan from this run, even with identical arrival settings.
before = _accepted.cache_info()
assert replay(refused)[2] == refused["digest"] and _accepted.cache_info() == before
for field in ("logical_bytes", "pages_written"):
    reject(write_volume, dict(refused, info=dict(refused["info"], **{field: 1})))
reject(write_volume, dict(refused, REFUSED_SLOTS={}))

controls = series("wire-controls")
with redirect_stdout(StringIO()) as table:
    control_report(controls, True)
assert table.getvalue().strip() in (repo / "docs/wire.md").read_text()
reject(control_report, controls)
with redirect_stdout(StringIO()):
    controls[1]["plan"]["poll_workers"] = 1
    reject(lambda rows: control_report(rows, True), controls)
minutes = series("cycle-minute")
with redirect_stdout(StringIO()) as table:
    wire_report(minutes, "minute")
assert table.getvalue().strip() in (repo / "docs/wire.md").read_text()
reject(wire_report, minutes)
assert len(minutes) == 4 and all(len(r["windows"]) == 60 for r in minutes)
gaps = series("cycle-gaps")
with redirect_stdout(StringIO()) as table:
    wire_report(gaps, "gaps")
assert table.getvalue().strip() in (repo / "docs/wire.md").read_text()
reject(lambda rows: wire_report(rows, "gaps"), minutes)
reject(lambda rows: wire_report(rows, "minute"), gaps)
g = gaps[1]
peak = max(g["windows"], key=lambda w: w["slow_rtt"])
for key, wrong in (("slow_tight", peak["slow_rtt"] + 1), ("slow_gap", peak["slow_rtt"] + 1),
                   ("max_rtt_gap_ns", peak["max_rtt_ns"] + 1), ("head_set", peak["late"] + 1),
                   ("head_tight", peak["late"] + 1), ("head_dispatch", peak["late"] + 1)):
    old, peak[key] = peak[key], wrong
    reject(lambda r: verify_gaps(r, r["GET_LATE"]), g)
    peak[key] = old
reject(lambda r: verify_gaps(r, dict(r["GET_LATE"], blocked=r["GET_LATE"]["blocked"] + 1)), g)
del peak["head_get"]
reject(wire_verify, g)
repeated = series("cycle-clock-repeat")
with redirect_stdout(StringIO()) as table:
    wire_report(repeated, "clock")
assert table.getvalue().strip() in (repo / "docs/proxy.md").read_text()
clocks = series("cycle-clock")
with redirect_stdout(StringIO()) as table:
    wire_report(clocks, "clock")
assert table.getvalue().strip() in (repo / "docs/proxy.md").read_text()
reject(lambda rows: wire_report(rows, "clock"), clocks[1:])
assert sum(r["clock"]["slow"] for r in clocks+repeated) == 17818
assert sum(r["clock"]["biggest"]["outside"] for r in clocks+repeated) == 12577
assert sum(r["clock"]["biggest"]["database"] for r in clocks+repeated) == 1337
assert sum(r["clock"]["slow"] for r in clocks) == 9712
assert sum(r["clock"]["biggest"]["outside"] for r in clocks) == 6894
heads = clocks[1]["clock"]["heads"]
assert sorted(h["slot"] for h in heads) == list(range(66448, 66468))
assert sum(h["behind"] for h in heads) == 3280
assert {h["owner"] for h in heads} == set(range(4))
clock = clocks[0]["clock"]
for obj, key in ((clock, "samples"), (clock["heads"][0], "slot"), (clock, "chains"), (clock, "slow"), (clock["biggest"], "database"),
                 (clock["totals"]["GET"], "admission"), (clock["over"], "return")):
    old, obj[key] = obj[key], 10**12
    reject(verify_clock, clocks[0])
    obj[key] = old
# Arbitrary offset between client and server clocks. The response can
# be visible to the proxy before the database returns from its send.
sample = SimpleNamespace(sent=50, finish=150, admitted=10020, ready=10060, output=10110)
parts = intervals(sample, (10010, 10085, 0, 0))
assert tuple(parts.values()) == (25, 10, 65, 0)
reject(lambda v: intervals(sample, v), (10021, 10085, 0, 0))
reject(lambda v: intervals(sample, v), (10010, 10055, 0, 0))
reject(lambda v: intervals(sample, v), (10010, 10111, 0, 0))
assert frames((0, 0, 277, 8201), "GET", 0, False, False) == 0
assert frames((0, 0, 277, 5), "GET", 0, False, True) == 1
reject(lambda v: frames(v, "GET", 0, False, False), (0, 0, 277, 5))
reject(lambda v: frames(v, "GET", 0, False, False), (0, 0, 278, 8201))

sys.path.insert(0, str(repo / "tools"))
from stream_check import latest

# Only the streaming memory measurement may use the peak_ prefix on
# network trials. Local exchange timestamps must stay out of these logs.
long_runs = series("cycle-stream")
with redirect_stdout(StringIO()) as table:
    wire_report(long_runs, "stream")
assert table.getvalue().strip() in (repo / "docs/stream.md").read_text()
reject(lambda rows: wire_report(rows, "stream"), list(reversed(long_runs)))
for trial in long_runs:
    assert trial["CAPACITY"]["offered"] == 4800000 and trial["CAPACITY"]["refused"] == 0
    versions = latest(trial["checked"], trial["CAPACITY"]["offered"])
    assert hashlib.sha256(b"".join(v.to_bytes(8, "little") for v in versions)).hexdigest() == trial["digest"]
    first = trial["windows"][0]
    first["peak_due_ns"] = 1
    reject(wire_verify, trial)
    del first["peak_due_ns"]
    rss = first.pop("peak_kib")
    reject(wire_verify, trial)
    first["peak_kib"] = rss
    for obj, key, wrong in ((trial["STREAM"], "peak_per_lane", 16385),
                            (trial["windows"][1], "peak_kib", 1),
                            (trial["plan"], "stream_slots", 1)):
        saved, obj[key] = obj[key], wrong
        reject(wire_verify, trial)
        obj[key] = saved

admission = series("cycle-admission")
with redirect_stdout(StringIO()) as table:
    wire_report(admission, "admission")
assert table.getvalue().strip() in (repo/"docs/admission.md").read_text()
versions = latest(7820, 60 * 16000)
expected = hashlib.sha256(b"".join(v.to_bytes(8, "little") for v in versions)).hexdigest()
assert {r["digest"] for r in admission} == {expected}
assert all(r["checked"] == 7820 and not r["CAPACITY"]["refused"] for r in admission)
assert [len(r["ADMISSION"]["times"]) for r in admission] == [0, 6000, 6000, 0]
reject(lambda rows: wire_report(rows, "admission"), admission[::-1])
joined = admission[1]
samples = joined["ADMISSION"]["times"]
for obj, key, bad in ((joined["info"], "mtls_handshakes", 21),
                      (joined["info"], "mtls_limit_refused", 1),
                      (joined["info"], "mtls_handshake_cpu_ns", 0),
                      (joined["info"], "mtls_pending", 1),
                      (joined["info"]["owners"][0], "accepted", 0),
                      (joined["ADMISSION"], "hz", 1), (joined["ADMISSION"], "cpu", 10),
                      (joined["ADMISSION"], "times", samples[:-1]),
                      (samples[0], 1, samples[0][0]), (samples[1], 0, -1),
                      (samples[-1], -1, joined["elapsed_ns"])):
    saved, obj[key] = obj[key], bad
    reject(admission_report.verify, joined)
    obj[key] = saved
assert admission_report.percentile(list(range(100))) == 98

def remote_trials(suite, p99):
    path = repo/f"docs/results/gce-cycle-{suite}.jsonl"
    rows = list(map(json.loads, path.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        wire_report(rows, suite, separate=True)
    assert table.getvalue().strip() in (repo/"docs/remote-tls.md").read_text()
    assert len(rows) == 8 and {r["digest"] for r in rows} == {expected}
    assert [r["GET"]["p99_ns"] for r in rows] == p99
    assert sum(len(r["ADMISSION"]["times"]) for r in rows) == 24000
    assert {write_volume(r) for r in rows} == {(691585112, 303979)}
    for row in rows:
        assert row["LOAD"]["completed"] == 960000 and not row["CAPACITY"]["refused"]
        assert row["checked"] == 7820 and row["CHURN"]["ttl_writes"] == 9000
        assert [row[f"GET_{n}"]["samples"] for n in (1024, 4096, 8192)] == [271201, 271865, 272934]
        assert [o["cpu"] for o in row["info"]["owners"]] == [2, 4, 6, 8]
    pair = rows[0]["kernels"]
    for bad in (dict(pair, client=pair["server"]), dict(pair, server="0"*64), None):
        reject(lambda data: wire_report(data, suite, separate=True), [dict(rows[0], kernels=bad), *rows[1:]])
    reject(admission_report.remote, [dict(rows[0], digest="bad"), *rows[1:]])
    reject(admission_report.remote, [dict(rows[0], GET_8192={"samples": 1}), *rows[1:]])
    return rows


# Keep the failed restart visible without crediting its expected version
# ledger as verified storage. The duplicate offsets exclude both commit pages.
failed = json.loads((repo/"docs/results/gce-pcie-failure.json").read_text())
assert "checked" not in failed and "reopened" not in failed
assert failed["failure"]["error"] == "reactor fenced: invalid record"
assert failed["LOAD"]["completed"] == 960000 and not failed["CAPACITY"]["refused"]
assert failed["GET"]["p99_ns"] == 47251455
assert [len(t["duplicates"]) for t in failed["failure"]["owners"]] == [0, 7, 13, 11]
assert all(2 <= page < 32768 for t in failed["failure"]["owners"] for page in t["duplicates"])
assert write_volume(failed) == (918923480, 404110)
assert replay(failed)[2] == failed["digest"]
# Each stored result must be checked, including on a repeated schedule.
# Expose fresh copies of the owner and version ledgers to the caller.
events, versions, digest = replay(failed)
first = versions[0]
events[0]["writes"] = -1
versions[0] = -1
before = _accepted.cache_info()
fresh, live, again = replay(failed)
assert fresh == failed["model"] and live[0] == first and again == digest
assert _accepted.cache_info().hits == before.hits + 1
for name in ("ttl_writes", "ttl_reads", "updated_reads"):
    reject(replay, dict(failed, CHURN=dict(failed["CHURN"], **{name: -1})))
reject(replay, dict(failed, GET_1024=dict(failed["GET_1024"], samples=-1)))
reject(replay, dict(failed, windows=[dict(w, refused=1) for w in failed["windows"]]))
reject(replay, dict(failed, plan=dict(failed["plan"], churn_ms=0)))
reject(replay, dict(failed, REFUSED_SLOTS={"s0": 1}))

with redirect_stdout(StringIO()) as table:
    pcie_tail.report(failed)
assert table.getvalue().strip() in (repo/"docs/remote-ssd.md").read_text()
with redirect_stdout(StringIO()):
    controls = pcie_tail.controls(repo/"docs/results")
    pcie_tail.compare(failed, controls)
    reject(lambda row: pcie_tail.compare(failed, [("bad", row)]), dict(failed, digest="wrong"))
floor, size, minimum, bursts = pcie_tail.bound(failed)
assert (floor, size, minimum) == (47185920, 8160, 6933)
assert [w["second"] for w in bursts] == [2, 11, 21, 30, 31, 40, 49, 58, 59]
assert sum(w["blocked_ns"] for w in bursts) == 1183425783497
assert [pcie_tail.stalled_connections(failed, 30, ms*10**6) for ms in (0, 20, 40, 47)] == [14, 12, 7, 4]
assert pcie_tail.stalled_connections(failed, 58, 0) == 10
assert all(not o["ring_limit_hits"] for o in failed["info"]["owners"])
assert max(o["ring_extra_max_ns"] for o in failed["info"]["owners"]) == 5821415
reject(lambda row: pcie_tail.stalled_connections(row, 30, 0),
       dict(failed, plan=dict(failed["plan"], clients=60)))
# At the first boundary, even the latest slot is already 62.5 µs old.
short = dict(failed, SET=dict(failed["SET"], max_ns=62500),
             windows=[dict(failed["windows"][0], max_ns=62500, backlog=1)])
reject(lambda row: pcie_tail.stalled_connections(row, 1, 0), short)
reject(pcie_tail.bound, dict(failed, windows=failed["windows"][1:]))
reject(pcie_tail.bound, dict(failed, DISPATCH=dict(failed["DISPATCH"], other_ns=0)))
# A window with a high enough RTT p99 could explain the entire tail.
# There is no positive lower bound on blocking for those requests.
windows = list(failed["windows"])
windows[1] = dict(windows[1], rtt_p99_ns=windows[1]["p99_ns"])
assert pcie_tail.bound(dict(failed, windows=windows))[2] == 0

# Separate from the failed direct restart. Every region was reset and
# reopened against a replay of the same stream on a fresh pair of VMs.
pcie = list(map(json.loads, (repo/"docs/results/gce-cycle-pcie.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    wire_report(pcie, "pcie", separate=True)
assert table.getvalue().strip() in (repo/"docs/remote-ssd.md").read_text()
assert [r["GET"]["p99_ns"] for r in pcie] == [
    2121727, 7913471, 2240511, 2404351, 2207743, 2113535, 2019327, 2125823]
pcie_digest = hashlib.sha256(b"".join(v.to_bytes(8, "little") for v in latest(58000, 960000))).hexdigest()
assert {r["digest"] for r in pcie} == {pcie_digest} and failed["digest"] == pcie_digest
assert sum(len(r["ADMISSION"]["times"]) for r in pcie) == 24000
for trial in pcie:
    assert trial["checked"] == 58000 and trial["verified_by_owner"] == [14422, 14703, 14439, 14436]
    assert sum(owner["expired"] for owner in trial["model"]) == 3286
    assert trial["info"]["scratch_device_pages"] == 98304000
    assert trial["LOAD"]["completed"] == 960000 and not trial["CAPACITY"]["refused"]
    assert trial["SET"]["samples"] == 144000 and trial["CHURN"]["ttl_writes"] == 9000
    assert admission_report.exact_deadlines(trial)["missed_seconds"] == 60
for key, bad in (("rebind_ns", 0), ("reopen_ns", 0), ("verified_by_owner", [58000, 0, 0, 0])):
    reject(validate, dict(pcie[0], **{key: bad}))
reject(validate, dict(pcie[0], info=dict(pcie[0]["info"], scratch_slot=2)))

receipts = list(map(json.loads, (repo/"docs/results/gce-pcie-restored.jsonl").read_text().splitlines()))
pcie_restore.validate(pcie, receipts)
assert {r["receipt"] for r in receipts} == {"00f06d7dbd98a7cd76bf4da7542e5f33745e3222cec8a0be065de08628ed6966"}
assert 2 * sum(r["checked_per_open"] for r in receipts) == 928000
for bad in (dict(receipts[0], receipt="0"*64), dict(receipts[0], manifest=receipts[1]["manifest"]),
            dict(receipts[0], generations=[1]*4), dict(receipts[0], changes=3),
            dict(receipts[0], kernels=pcie[0]["kernels"]), dict(receipts[0], expired=0)):
    reject(lambda rows: pcie_restore.validate(pcie, rows), [bad, *receipts[1:]])


def check_peak():
    from cycle_ledger import key_id, layout
    owner = layout(58000)[key_id(0, 58000)]
    # Slot 0 is a SET followed by GETs due 1.25 and 2.50 ms later.
    peak = dict(second=1, slot=0, op="SET", origin=0, owner=owner, dispatch=50000,
                rtt=3000000, wait=2350000, spans=[0, 0, 2000000]+[0]*10)
    detail = dict(behind=dict(SET=2350000, GET=0), peaks=[peak])
    pcie_trace.verify_peaks(pcie[0], detail)
    for wrong in (dict(peak, wait=2350001), dict(peak, second=2), dict(peak, op="GET"),
                  dict(peak, owner=(owner+1)%4), dict(peak, spans=[1])):
        reject(lambda arg: pcie_trace.verify_peaks(pcie[0], dict(detail, peaks=[arg])), wrong)


check_peak()


def space_trials(suite, p99):
    path = repo/f"docs/results/gce-cycle-{suite}.jsonl"
    rows = list(map(json.loads, path.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        wire_report(rows, suite, separate=True)
    assert table.getvalue().strip() in (repo/"docs/ssd-space.md").read_text()
    assert [r["GET"]["p99_ns"] for r in rows] == p99
    for r in rows:
        seconds = r["plan"]["seconds"]
        assert r["LOAD"]["completed"] == seconds * 16000 and not r["CAPACITY"]["refused"]
        assert r["SET"]["samples"] == seconds * 2400 and r["checked"] == 58000
        assert admission_report.exact_deadlines(r)["missed_seconds"] == seconds
        assert r["info"]["scratch_device_pages"] == 98304000
        if seconds == 60:
            assert r["digest"] == pcie_digest
    return rows


space = space_trials("pcie-space", [1972223, 665599, 844799, 2248703, 2232319, 650239, 673791, 2043903])
assert sum(r["LOAD"]["completed"] for r in space) == 4864000
# A shared extent can avoid a rounding boundary for each follower.
# Neither publications nor cleaning can be discounted as grouped SETs.
for r in space:
    m = r["info"]
    _, pages = write_volume(r)
    floor = pages + m["commit_generations"] + sum(
        o["expiry_commits"] + o["ring_relocated_pages"] - o["joined_sets"] for o in m["owners"])
    assert floor <= m["pages_written"] < floor + sum(o["joined_sets"] for o in m["owners"])
    reject(write_volume, dict(r, info=dict(m, pages_written=floor-1)))
traces = list(map(json.loads, (repo/"docs/results/gce-pcie-traces.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    pcie_trace.report(space, traces)
assert table.getvalue().strip() in (repo/"docs/ssd-space.md").read_text()
assert sum(t["tail_blocked"] for t in traces[1:3]) == 13590
assert sum(t["large"]["GET"]["queue_majority"] for t in traces[1:3]) == 2769
assert sum(t["budget"]["combined"] for t in (traces[0], traces[3])) == 408190
t = traces[0]
for bad in (dict(t, blockers=dict(t["blockers"], queue=0)), dict(t, budget=dict(t["budget"], both=0)),
            dict(t, blocked=t["blocked"]+1), dict(t, trace_sha256="bad"), traces[1],
            dict(t, storage=dict(t["storage"], owners=t["storage"]["owners"][:-1]))):
    reject(lambda trace: pcie_trace.verify(space[2], trace), bad)

sockets = space_trials("pcie-sockets", [2011135, 1265663, 543743, 650239, 658431, 531455, 1366015, 2007039])
assert sum(r["LOAD"]["completed"] for r in sockets) == 7680000
for a, b in ((0, 1), (3, 2), (4, 5), (7, 6)):
    before, after = sockets[a], sockets[b]
    assert (before["plan"]["clients"], after["plan"]["clients"]) == (20, 60)
    assert before["info"]["nvme_shard_pages"] == after["info"]["nvme_shard_pages"]
    assert before["GET"]["p99_ns"] > after["GET"]["p99_ns"]
    assert after["DISPATCH"]["blocked_ns"] < before["DISPATCH"]["blocked_ns"] / 3
    if before["info"]["checkpoints"]:
        assert before["GET"]["rtt_p99_ns"] < after["GET"]["rtt_p99_ns"]
reject(socket_counts, dict(sockets[1], STREAM=dict(sockets[1]["STREAM"], gets0=1)))
reject(validate, dict(sockets[1], plan=dict(sockets[1]["plan"], key_lanes=60)))

minute_trials = space_trials("pcie-minute", [2095103])
peaks = json.loads((repo/"docs/results/gce-pcie-peaks.jsonl").read_text())
with redirect_stdout(StringIO()) as table:
    pcie_trace.report(minute_trials, [peaks])
assert table.getvalue().strip() in (repo/"docs/ssd-space.md").read_text()
assert len(peaks["peaks"]) == 60 and sum(p["op"] == "SET" for p in peaks["peaks"]) == 59
assert sum(p["spans"][2]*2 > p["rtt"] for p in peaks["peaks"]) == 34
assert sum(p["spans"][7]*2 > p["rtt"] for p in peaks["peaks"]) == 4
assert peaks["large"]["GET"]["queue_majority"] == 3917
assert peaks["behind"]["SET"] == 29294545430
reject(lambda t: pcie_trace.verify(minute_trials[0], t), dict(peaks, peaks=peaks["peaks"][::-1]))
# The first direct attachment failed. Only the subsequent controlled
# restarts enter these totals. Cold restore checks are counted separately.
local = pcie_queue.read(repo/"docs/results/docker-maintenance.jsonl")
with redirect_stdout(StringIO()):
    maintenance_report.report(local)
assert [i["run"] for i in local] == ["trace1", "tmp-plain", "tmp-trace"]
reject(validate, local[0]["row"])  # A local fixture must fail the PCIe checks.
rotation = pcie_queue.read(repo/"docs/results/docker-rotation.jsonl")
assert [r["info"]["scratch_descriptor_pages"] for r in rotation] == [2, 512]
assert [r["rotation_trial"] for r in rotation] == [1, 2]
assert len({r["digest"] for r in rotation}) == 1
for row in rotation:
    maintenance_report.verify(dict(row=row))
    reject(validate, row)
    reject(maintenance_report.verify, dict(row=dict(row, rotation_trial=3)))
    reject(maintenance_report.verify, dict(row=dict(row, info=dict(row["info"], scratch_descriptor_pages=10))))
    assert row["info"]["checkpoints"] > 0 and row["info"]["commit_generations"] > 4 * 512
resident = pcie_queue.read(repo/"docs/results/docker-cache.jsonl")
assert [r["cache_trial"] for r in resident] == [5, 6]
assert [r["info"]["cache_mib"] for r in resident] == [512, 0]
assert len({r["digest"] for r in resident}) == 1
for row in resident:
    maintenance_report.verify(dict(row=row))
    reject(validate, row)
    reject(maintenance_report.verify, dict(row=dict(row, reopened_cache_mib=512)))
    reject(maintenance_report.verify, dict(row=dict(row, SIZ=dict(row["SIZ"], samples=136001))))
    reject(maintenance_report.verify, dict(row=dict(row, SIZ=dict(row["SIZ"], **{"8192_samples": 1}))))
    reject(maintenance_report.verify, dict(row=dict(row, cache_trial=1)))
    reject(maintenance_report.verify, dict(row=dict(row, info=dict(row["info"], trial_cache_page_misses=1))))
from cache_report import cache_counts, partial_report, report as cache_report
partial_rows = pcie_queue.read(repo/"docs/results/docker-partial.jsonl")
assert [r["cache_trial"] for r in partial_rows] == [9, 10]
assert [r["info"]["cache_mib"] for r in partial_rows] == [256, 496]
for row in partial_rows:
    maintenance_report.verify(dict(row=row))
    assert row["digest"] == resident[0]["digest"] and row["reopened_cache_mib"] == 0
    assert min(cache_counts(row)) > 0
    reject(validate, row)
    for name in ("trial_cache_page_hits", "trial_cache_page_misses", "trial_pages_read"):
        reject(maintenance_report.verify, dict(row=dict(row, info=dict(row["info"], **{name: 0}))))
r = resident[0]
reject(maintenance_report.verify, dict(row=dict(r, info=dict(r["info"], trial_pages_read=1))))
for counter in ("cached_gets", "unplanned_gets", "cached_expiry_sources"):
    owners = [dict(o) for o in r["info"]["owners"]]
    owners[0][counter] = 0
    reject(maintenance_report.verify, dict(row=dict(r, info=dict(r["info"], owners=owners))))
items = pcie_queue.read(repo/"docs/results/gce-pcie-maintenance.jsonl")
maintenance = [i["row"] for i in items]
restored = pcie_queue.read(repo/"docs/results/gce-maintenance-restored.jsonl")
pcie_restore.validate(maintenance, restored)
reject(lambda bad: pcie_restore.validate(maintenance, bad), receipts)
assert sum(2*r["checked_per_open"] for r in restored) == 928000
with redirect_stdout(StringIO()) as table:
    maintenance_report.report(items)
    pcie_tail.compare(failed, controls + [(i["run"], i["row"]) for i in items])
assert table.getvalue().strip() in (repo/"docs/maintenance-queue.md").read_text()
assert len(maintenance) == 8 and sum("tail" in item for item in items) == 4
assert sum(w["late"] for r in maintenance for w in r["windows"]) == 5673447
assert [sum(w.get(k, 0) for r in maintenance for w in r["windows"])
        for k in ("slow_rtt", "slow_tight", "slow_gap")] == [2815065, 2808629, 102]
for item in items:
    if "queue" in item:
        t = item["queue"]["SET"]
        assert .972 < sum(t["maintenance"])/(t["queue"]-t["active"]) < .976
        assert .699 < item["tail"]["writes"]/item["tail"]["elapsed"] < .722
assert all(not r["CAPACITY"]["refused"] for r in maintenance)
i = items[0]
q = i["queue"]
reject(lambda data: pcie_queue.verify(i["row"], i["trace"], data),
       dict(q, SET=dict(q["SET"], maintenance=[q["SET"]["queue"]]*8)))
reject(lambda data: blocked_queue.verify(i["row"], i["trace"], data),
       dict(i["tail"], writes=i["tail"]["writes"]+1))
reject(lambda data: blocked_queue.verify(i["row"], i["trace"], data),
       dict(i["tail"], stages=dict(i["tail"]["stages"], descriptor=[-1, 1])))
reject(maintenance_report.verify, dict(i, counts=[[[0, 0], [0, 0]]]*4))
recordings = pcie_queue.read(repo/"docs/results/gce-pcie-commands.jsonl")
with redirect_stdout(StringIO()) as table:
    maintenance_report.report(recordings)
assert table.getvalue().strip() in (repo/"docs/ssd-commands.md").read_text()
assert len(recordings) == 4 and [i for i, t in enumerate(recordings) if "commands" in t] == [0, 3]
tagged = [t for t in recordings if "commands" in t]
assert [pcie_commands.concurrent(t["commands"])["aligned"] for t in tagged] == [1142, 1151]
classes = [o for t in tagged for o in t["commands"]]
assert sum(o["descriptor"][0] for o in classes) == 13416
assert sum(o["data"][0] for o in classes) == 37
assert sum(o["stages"] for o in classes) == sum(o["covered"] for o in classes) == 7002
chosen = recordings[0]
rows = chosen["commands"]
for change in (dict(intervals=[]), dict(stages=0), dict(before_callback=rows[0]["elapsed"]+1),
               dict(max_descriptors=0), dict(data=[0, 0, 1]), dict(foreground=0)):
    reject(pcie_commands.verify, dict(chosen, commands=[dict(rows[0], **change), *rows[1:]]))
guarded = pcie + space + sockets + minute_trials + maintenance + [r["row"] for r in recordings]
assert [r["info"]["scratch_slot"] for r in guarded] == list(range(1, 38))
assert sum(r["checked"] for r in guarded) == 2146000
assert sum(r["LOAD"]["completed"] for r in guarded) == 32704000
assert sum(r["SET"]["samples"] for r in guarded) == 4905600
assert sum(len(r["windows"]) for r in guarded) == 2044
assert all(w["p99_ns"] >= 250000 for r in guarded for w in r["windows"])

from rotation_report import report as rotation_report, pairs as rotation_pairs

rotated = pcie_queue.read(repo/"docs/results/gce-rotation.jsonl")
with redirect_stdout(StringIO()) as table:
    rotation_report(rotated)
assert table.getvalue().strip() in (repo/"docs/descriptor-rotation.md").read_text()
assert len(rotated) == 8
for control, experiment in rotation_pairs(rotated):
    x, y = control["row"], experiment["row"]
    assert x["info"]["scratch_descriptor_pages"] == 2 and y["info"]["scratch_descriptor_pages"] == 512
    assert x["GET"]["p99_ns"] > y["GET"]["p99_ns"] > 250000
    assert x["SET"]["p99_ns"] > y["SET"]["p99_ns"]
    assert x["DISPATCH"]["blocked_ns"] > y["DISPATCH"]["blocked_ns"]
    reject(wire_verify, dict(y, rotation_trial=x["rotation_trial"]))
    reject(wire_verify, dict(y, info=dict(y["info"], scratch_descriptor_pages=2)))
reject(rotation_pairs, rotated[::-1])
reject(rotation_pairs, rotated[:-1])
for width, count, stages, misses in ((2, 13548, 5031, 3142019), (512, 64, 0, 3140658)):
    arms = [r for r in rotated if r["row"]["info"]["scratch_descriptor_pages"] == width]
    observations = [owner for a in arms for owner in a.get("commands", ())]
    assert len(observations) == 8
    assert sum(o["descriptor"][0] for o in observations) == count
    assert sum(o["stages"] for o in observations) == stages
    assert sum(w["late"] for a in arms for w in a["row"]["windows"]) == misses
    assert all(a["row"]["GET"]["max_ns"] < 47185920 for a in arms)
all_restarts = guarded + [item["row"] for item in rotated]
assert len(all_restarts) == 45 and sum(r["checked"] for r in all_restarts) == 2610000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 40384000
assert sum(r["SET"]["samples"] for r in all_restarts) == 6057600
assert sum(len(r["windows"]) for r in all_restarts) == 2524
assert all(w["p99_ns"] >= 250000 for r in all_restarts for w in r["windows"])


from admission_report import exact_deadlines

cached_runs = pcie_queue.read(repo/"docs/results/gce-cache.jsonl")
with redirect_stdout(StringIO()) as table:
    cache_report(cached_runs)
assert table.getvalue().strip() in (repo/"docs/resident-reads.md").read_text()
reject(cache_report, cached_runs[::-1])
reject(cache_report, cached_runs[:-1])
measured = [item["row"] for item in cached_runs]
assert [r["cache_trial"] for r in measured] == list(range(1, 9))
for r in measured:
    reject(wire_verify, dict(r, cache_trial=1 + r["cache_trial"]%8))
    reject(wire_verify, dict(r, reopened_cache_mib=512))
    reject(wire_verify, dict(r, info=dict(r["info"], scratch_descriptor_pages=2)))
    if r["info"]["cache_mib"]:
        assert cache_counts(r)[1] == 0
assert all(r["GET"]["max_ns"] < 11150000 for r in measured)
for mib, cache_totals in ((0, (12387727, 0, 3101177, 240, 0)), (512, (0, 12495612, 10287, 3, 4))):
    group = [r for r in measured if r["info"]["cache_mib"] == mib]
    assert len(group) == 4
    stats = [exact_deadlines(r) for r in group]
    assert (sum(r["info"]["trial_pages_read"] for r in group),
            sum(r["info"]["trial_cache_page_hits"] for r in group),
            sum(d["late"] for d in stats), sum(d["missed_seconds"] for d in stats),
            sum(d["meets_get_p99"] for d in stats)) == cache_totals
assert sum(r["GET_8192"]["p99_ns"] < 250000 for r in measured) == 3
for r in measured:
    m = r["info"]
    payload, data_pages = write_volume(r)
    assert (payload, data_pages) == (918923480, 404110)
    ratio = m["pages_written"] * 4096 / payload
    joined = sum(o["joined_sets"] for o in m["owners"])
    if m["cache_mib"]:
        assert 6.015 <= ratio < 6.025 and 3 <= joined <= 168
    else:
        assert 5.87 <= ratio < 5.9 and 10255 <= joined <= 12288
    assert 264_000_000 <= r["rebind_ns"] < 270_000_000
    assert 1_130_000_000 <= r["reopen_ns"] < 1_240_000_000


partial_runs = pcie_queue.read(repo/"docs/results/gce-partial.jsonl")
with redirect_stdout(StringIO()) as table:
    partial_report(partial_runs)
assert table.getvalue().strip() in (repo/"docs/resident-reads.md").read_text()
reject(partial_report, partial_runs[::-1])
reject(partial_report, partial_runs[:-1])
assert [r["cache_trial"] for r in partial_runs] == [9, 10, 11, 12]
assert [exact_deadlines(r)["missed_seconds"] for r in partial_runs] == [60, 59, 59, 60]
for r in partial_runs:
    assert r["digest"] == measured[0]["digest"] and not exact_deadlines(r)["meets_get_p99"]
    reject(wire_verify, dict(r, cache_trial=r["cache_trial"]-8))
    reject(wire_verify, dict(r, info=dict(r["info"], cache_mib=512)))
    reject(wire_verify, dict(r, reopened_cache_mib=512))
    reject(wire_verify, dict(r, info=dict(r["info"], trial_pages_read=0)))
near = partial_runs[1:3]
assert sum(cache_counts(r)[1] for r in near) == 52460
assert sum(exact_deadlines(r)["late"] for r in near) == 58451
all_restarts += measured + partial_runs
assert len(all_restarts) == 57 and sum(r["checked"] for r in all_restarts) == 3306000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 51904000
assert sum(r["SET"]["samples"] for r in all_restarts) == 7785600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(len(r["windows"]) for r in all_restarts) == 3244
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 239
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 4


# Repeat both descriptor placements with separate client and publication
# timing and keep every uninstrumented control in the recovery counts.
paired_runs = pcie_queue.read(repo/"docs/results/gce-paired-rotation.jsonl")
assert [r["rotation_trial"] for r in paired_runs] == list(range(1,9))
for row in paired_runs:
    wire_verify(row)
assert not ({tuple(r["kernels"].values()) for r in all_restarts} &
            {tuple(r["kernels"].values()) for r in paired_runs})
all_restarts += paired_runs
assert len(all_restarts) == 65 and sum(r["checked"] for r in all_restarts) == 3770000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 59584000
assert sum(r["SET"]["samples"] for r in all_restarts) == 8937600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(len(r["windows"]) for r in all_restarts) == 3724
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 239
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 4


# Repeat the cache comparison with both socket endpoints on a fresh pair.
delivery_items = pcie_queue.read(repo/"docs/results/gce-delivery-cache.jsonl")
assert len(rotation_pairs(delivery_items, cache=True)) == 4
delivery_runs = [item["row"] for item in delivery_items]
assert not ({tuple(r["kernels"].values()) for r in all_restarts} &
            {tuple(r["kernels"].values()) for r in delivery_runs})
all_restarts += delivery_runs
assert len(all_restarts) == 73 and sum(r["checked"] for r in all_restarts) == 4234000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 67264000
assert sum(r["SET"]["samples"] for r in all_restarts) == 10089600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(len(r["windows"]) for r in all_restarts) == 4204
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 260
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 4


# Keep all four control minutes, including both untraced schedules.
duty_items = pcie_queue.read(repo/"docs/results/gce-duty.jsonl")
duty_runs = [item["row"] for item in duty_items]
assert [r["case"] for r in duty_runs] == wire_order("pcie-duty")
assert not ({tuple(r["kernels"].values()) for r in all_restarts} &
            {tuple(r["kernels"].values()) for r in duty_runs})
for item in duty_items:
    maintenance_report.verify(item)
all_restarts += duty_runs
assert len(all_restarts) == 81 and sum(r["checked"] for r in all_restarts) == 4698000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 74944000
assert sum(r["SET"]["samples"] for r in all_restarts) == 11241600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 36
assert sum(len(r["windows"]) for r in all_restarts) == 4684
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 260
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 4


# A second cold scan of the same slots does not count as another interruption.
ahead_items = pcie_queue.read(repo/"docs/results/gce-reclaim-probes.jsonl")
ahead_runs = [item["row"] for item in ahead_items]
assert [r["case"] for r in ahead_runs] == wire_order("pcie-ahead")
assert not ({tuple(r["kernels"].values()) for r in all_restarts} &
            {tuple(r["kernels"].values()) for r in ahead_runs})
for item in ahead_items:
    maintenance_report.verify(item)
all_restarts += ahead_runs
assert len(all_restarts) == 89 and sum(r["checked"] for r in all_restarts) == 5162000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 82624000
assert sum(r["SET"]["samples"] for r in all_restarts) == 12393600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 44
assert sum(len(r["windows"]) for r in all_restarts) == 5164
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 260
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 4


source_items = pcie_queue.read(repo/"docs/results/gce-source.jsonl")
source_runs = [item["row"] for item in source_items]
assert [r["case"] for r in source_runs] == wire_order("pcie-source")
assert not ({tuple(r["kernels"].values()) for r in all_restarts} &
            {tuple(r["kernels"].values()) for r in source_runs})
for item in source_items:
    maintenance_report.verify(item)
all_restarts += source_runs
assert len(all_restarts) == 97 and sum(r["checked"] for r in all_restarts) == 5626000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 90304000
assert sum(r["SET"]["samples"] for r in all_restarts) == 13545600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 52
assert sum(len(r["windows"]) for r in all_restarts) == 5644
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 260
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 4
assert sum(len(r["windows"]) == 60 for r in all_restarts) == 93


slot_runs = list(map(json.loads, (repo/"docs/results/gce-reply-slots.jsonl").read_text().splitlines()))
assert [r["case"] for r in slot_runs] == wire_order("pcie-slots")
wire_hosts.same_pair(slot_runs, required=True)
assert not ({tuple(r["kernels"].values()) for r in all_restarts} &
            {tuple(r["kernels"].values()) for r in slot_runs})
all_restarts += slot_runs
assert len(all_restarts) == 105 and sum(r["checked"] for r in all_restarts) == 6090000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 97984000
assert sum(r["SET"]["samples"] for r in all_restarts) == 14697600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 60
assert sum(len(r["windows"]) for r in all_restarts) == 6124
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 272
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 4
assert sum(len(r["windows"]) == 60 for r in all_restarts) == 101


tcp_items = list(map(json.loads, (repo/"docs/results/gce-reply-tcp.jsonl").read_text().splitlines()))
tcp_rows = [item["row"] for item in tcp_items]
assert [r["case"] for r in tcp_rows] == wire_order("pcie-cache")
wire_hosts.same_pair(tcp_rows, required=True)
assert not ({tuple(r["kernels"].values()) for r in all_restarts} &
            {tuple(r["kernels"].values()) for r in tcp_rows})
all_restarts += tcp_rows
assert len(all_restarts) == 113 and sum(r["checked"] for r in all_restarts) == 6554000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 105664000
assert sum(r["SET"]["samples"] for r in all_restarts) == 15849600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 68
assert sum(len(r["windows"]) for r in all_restarts) == 6604
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 447
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 6
assert sum(len(r["windows"]) == 60 for r in all_restarts) == 109

for name in ("hosts","compact"):
    batch = list(map(json.loads,(repo/f"docs/results/pipeline/{name}.jsonl").read_text().splitlines()))
    wire_hosts.same_pair(batch,required=True)
    assert len(batch) == 20 and batch[0]["kernels"] not in [r["kernels"] for r in all_restarts]
    all_restarts += batch
assert len(all_restarts) == 153 and sum(r["checked"] for r in all_restarts) == 8874000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 134464000
assert sum(r["SET"]["samples"] for r in all_restarts) == 20169600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 108
assert sum(len(r["windows"]) for r in all_restarts) == 9004
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 687
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 10

extended = list(map(json.loads,(repo/"docs/results/pipeline/sustain.jsonl").read_text().splitlines()))
wire_hosts.same_pair(extended,required=True)
assert len(extended) == 4 and [r["info"]["scratch_slot"] for r in extended] == [62,63,64,65]
assert all(len(r["windows"]) == 240 and r["plan"]["rate"] == 16000 for r in extended)
all_restarts += extended
assert len(all_restarts) == 157 and sum(r["checked"] for r in all_restarts) == 9106000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 149824000
assert sum(r["SET"]["samples"] for r in all_restarts) == 22473600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 112
assert sum(len(r["windows"]) for r in all_restarts) == 9964
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 1647
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 14

probes = list(map(json.loads,(repo/"docs/results/pipeline/probes.jsonl").read_text().splitlines()))
wire_hosts.same_pair(probes,required=True)
assert len(probes) == 20 and probes[0]["kernels"] not in [r["kernels"] for r in all_restarts]
assert [r["info"]["scratch_slot"] for r in probes] == list(range(122,142))
all_restarts += probes
assert len(all_restarts) == 177 and sum(r["checked"] for r in all_restarts) == 10266000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 169024000
assert sum(r["SET"]["samples"] for r in all_restarts) == 25353600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 132
assert sum(len(r["windows"]) for r in all_restarts) == 11164
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 1647
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 14


polls = list(map(json.loads,(repo/"docs/results/pipeline/polls.jsonl").read_text().splitlines()))
wire_hosts.same_pair(polls,required=True)
assert len(polls) == 8 and polls[0]["kernels"] not in [r["kernels"] for r in all_restarts]
assert [r["info"]["scratch_slot"] for r in polls] == [122,126,127,131,132,136,137,141]
all_restarts += polls
assert len(all_restarts) == 185 and sum(r["checked"] for r in all_restarts) == 10730000
assert sum(r["LOAD"]["completed"] for r in all_restarts) == 176704000
assert sum(r["SET"]["samples"] for r in all_restarts) == 26505600
assert sum(r["CAPACITY"]["refused"] for r in all_restarts) == 0
assert sum(r["info"].get("scratch_descriptor_pages") == 512 for r in all_restarts) == 140
assert sum(len(r["windows"]) for r in all_restarts) == 11644
assert sum(len(r["windows"])-exact_deadlines(r)["missed_seconds"] for r in all_restarts) == 1647
assert sum(exact_deadlines(r)["meets_get_p99"] for r in all_restarts) == 14

def check_maintenance():
    import tempfile
    from owner_watch import EVENT, HEADER, LIMIT

    def snapshot(*events):
        with tempfile.TemporaryFile() as output:
            output.write(HEADER.pack(3, 0, 10, 100, len(events), 0, 3, LIMIT))
            for kind, *stamps in events:
                output.write(EVENT.pack(ord(kind), *stamps))
            output.flush()
            slices = []
            owner_watch.snapshot(output.fileno(), 1, 20, 70, timing=True, slices=slices)
            return slices[0]

    def write_sample(event):
        with tempfile.TemporaryFile() as output:
            output.write(HEADER.pack(4, 0, 10, 800000, 2, 0, 100, LIMIT))
            output.write(EVENT.pack(ord("D"), 20, 250020, 1, 250020, 140000))
            output.write(EVENT.pack(ord("B"), *event))
            output.flush()
            writes = []
            owner_watch.snapshot(output.fileno(), 1, 20, 700000, timing=True, writes=writes)
            return writes[0]
    assert [w[0] for w in write_sample((250020, 500020, 0, 500020, 250000))] == ["D", "B"]
    for bad in [(250019, 500019, 0, 500019, 250000), (250020, 500019, 0, 500019, 249999),
                (250020, 500020, 0, 500020, 249999)]:
        reject(write_sample, bad)

    # A slow body, a grouped foreground descriptor and both maintenance
    # types in one complete bin. Ignore the command in the following bin.
    start = owner_watch.NS
    events = [(op, start+a, start+b, 29, start+b, 40000) for op, a, b in
              [("B", 1, 300001), ("D", 300010, 1400000), ("D", 1500000, 1800000),
               ("D", 2100000, 2400000), ("B", start, start+300000)]]
    groups = [(start+300020, start+1400100, start+1450000)]
    work = [("C", [start+1450000, start+2000000]), ("E", [start+2000000, start+2600000])]
    def classify(samples):
        return pcie_commands.split(samples, groups, work, 1, [[0]*5+[4, 0, 0]])
    # Four distinct owners must be simultaneously outstanding. Touching
    # endpoints or a chain with no common instant do not count.
    def concurrent(ranges):
        return pcie_commands.concurrent([dict(intervals=[span]) for span in ranges])
    assert concurrent([(i, i+1) for i in range(4)])["groups"] == 4
    assert concurrent([(i, i+2) for i in range(4)])["four"] == 0
    assert concurrent([(0, 500000), (0, 500001), (1, 500001), (250000, 549999)])["aligned"] == 1
    assert concurrent([(0, 500000), (0, 500001), (1, 500001), (250000, 550000)])["aligned"] == 0
    stats = classify(events)
    assert stats["min_descriptors"] == stats["max_descriptors"] == 3
    assert stats["data"] == [1, 0, 0] and stats["descriptor"] == [3, 0, 0]
    assert all(stats[k] == 1 for k in ("foreground", "cleaning", "expiry", "stages",
                                       "matched", "tight", "covered"))
    assert stats["before_callback"] == 1099980 and stats["elapsed"] == 1100080
    reject(classify, events[1:])
    reject(classify, [("D", *events[0][1:]), *events[1:]])

    clean = ("C", 15, 50, 20, 25, 30)
    expiry = ("E", 50, 65, 53, 56, 59)
    skipped = ("X", 70, 80, 71, 72, 80)
    events = snapshot(clean, expiry, skipped, ("C", 90, 0, 0, 0, 0))
    assert len(events) == 3
    for invalid in [("X", 55, 60, 56, 57, 58), ("E", 49, 65, 53, 56, 59),
                    ("C", 56, 0, 0, 0, 0), ("C", 56, 65, 62, 59, 64)]:
        reject(lambda event: snapshot(clean, event), invalid)
    # Compare every nanosecond with a direct foreground-first classifier.
    for left in range(5, 85):
        for right in range(left, 86):
            spans = pcie_queue.uncovered(events, [(left, right)])
            times = {n: k for a, b, k in spans for n in range(a, b)}
            assert len(times) == sum(b-a for a, b, _ in spans)
            assert times == {n: i + (0 if op == "C" else 4)
                             for op, points in events
                             for i, (a, b) in enumerate(zip(points, points[1:]))
                             for n in range(a, b) if not left <= n < right}


check_maintenance()


def check_queue_overlap():
    combined = pcie_queue.union([(8, 11), (0, 3), (2, 4), (0, 1), (12, 19), (11, 12)])
    assert combined == [(0, 4), (8, 19)]
    groups = [(1, 2, 3, 5, 6), (7, 7, 8, 11, 12)]
    for start in range(14):
        for stop in range(start, 14):
            times = [0]*4
            pcie_queue.charge(times, groups, [6, 12], start, stop)
            assert times == [sum(group[i] <= t < group[i+1] for t in range(start, stop) for group in groups)
                             for i in range(4)]
    results = pcie_queue.read(repo/"docs/results/gce-pcie-queue.jsonl")
    with redirect_stdout(StringIO()) as table:
        pcie_queue.report(space[2:6]+minute_trials, traces+[peaks], results)
    assert table.getvalue().strip() in (repo/"docs/ssd-space.md").read_text()
    row, trace, detail = minute_trials[0], peaks, results[-1]
    assert sum(detail["commits"]) == 131615
    assert 0.40 < 1-detail["SET"]["active"]/detail["SET"]["queue"] < 0.42
    for bad in (dict(detail, commits=[0]*4), dict(detail, trace_sha256="bad"),
                dict(detail, SET=dict(detail["SET"], active=0)),
                dict(detail, GET=dict(detail["GET"], publication=[0, 0, -1, 0]))):
        reject(lambda data: pcie_queue.verify(row, trace, data), bad)
    reject(lambda raw: pcie_queue.analyze(row, trace, raw), b"wrong recording")


check_queue_overlap()

remote_proxy = remote_trials("turnover", [236287, 267263, 1495039, 637951, 658431, 1579007, 248319, 239359])
assert sum(r["GET"]["p99_ns"] < 250000 for r in remote_proxy) == 3
assert all(r["GET_8192"]["p99_ns"] > 250111 for r in remote_proxy)
assert admission_report.exact_deadlines(remote_proxy[6])["missed_seconds"] == 16
assert sum(w["p99_ns"] >= 250000 for w in remote_proxy[6]["windows"]) == 17
reject(admission_report.exact_deadlines, dict(remote_proxy[0], windows=remote_proxy[0]["windows"][:-1]))
reject(admission_report.exact_deadlines, dict(remote_proxy[0], GET=dict(remote_proxy[0]["GET"], p99_ns=300000)))
assert admission_report.deadline_counts(remote_proxy[3:5]) == (1632000, 147, 83898, 96, 1417, 85558, 336)

remote_worker = remote_trials("handoff", [238591, 235519, 231423, 643071, 632831, 236031, 233215, 220415])
reject(lambda rows: wire_report(rows, "pcie", separate=True), remote_worker)
assert sum(admission_report.exact_deadlines(r)["meets_get_p99"] for r in remote_worker) == 6
worker_pair = [remote_worker[2], remote_worker[5]]
assert [r["GET_8192"]["p99_ns"] for r in worker_pair] == [244991, 251135]
assert [admission_report.exact_deadlines(r)["missed_seconds"] for r in worker_pair] == [0, 2]
assert admission_report.deadline_counts(worker_pair) == (1632000, 151, 6743, 121, 587, 7602, 339)
assert admission_report.deadline_counts(remote_worker[3:5]) == (1632000, 71, 78824, 64, 1055, 80014, 231)
assert all(r["info"]["mtls_handoffs"] == 6021 for r in worker_pair)

turnover = series("cycle-turnover")
with redirect_stdout(StringIO()) as table:
    wire_report(turnover, "turnover")
assert table.getvalue().strip() in (repo/"docs/admission.md").read_text()
assert len(turnover) == 8 and {r["digest"] for r in turnover} == {expected}
assert [(r["route"], r["ADMISSION"]["hz"]) for r in turnover] == [
    ("mtls", 0), ("peer", 0), ("peer", 100), ("mtls", 100),
    ("mtls", 100), ("peer", 100), ("peer", 0), ("mtls", 0)]
assert all(r["checked"] == 7820 and not r["CAPACITY"]["refused"] for r in turnover)
reject(lambda rows: wire_report(rows, "turnover"), turnover[::-1])
proxy, native = turnover[2:4]
for obj, key, bad in ((proxy["backend"], "stot", 21), (proxy["backend"], "econ", 1),
                      (proxy["proxy"]["workers"][0], "cpu", 3), (proxy["proxy"], "busy", 0),
                      (proxy["info"], "native_mtls", 1), (proxy["ADMISSION"], "hz", 0)):
    saved, obj[key] = obj[key], bad
    reject(wire_verify, proxy)
    obj[key] = saved
for row, field in ((native, "mtls_handshake_cpu_ns"), (proxy, "mtls_pending")):
    row["info"][field] = 0
    reject(admission_report.verify, row)
    del row["info"][field]
handoff = series("cycle-handoff")
with redirect_stdout(StringIO()) as table:
    wire_report(handoff, "handoff")
assert table.getvalue().strip() in (repo/"docs/admission.md").read_text()
assert len(handoff) == 8 and {r["digest"] for r in handoff} == {expected}
assert [(r["info"].get("mtls_handshake_cpu"), r["ADMISSION"]["hz"]) for r in handoff] == [
    (None, 0), (5, 0), (5, 100), (None, 100), (None, 100), (5, 100), (5, 0), (None, 0)]
assert all(r["checked"] == 7820 and not r["CAPACITY"]["refused"] for r in handoff)
reject(lambda rows: wire_report(rows, "handoff"), handoff[::-1])
reject(lambda rows: wire_report(rows, "handoff", separate=True), handoff)
worker, inline = handoff[2:4]
# A clock sample exactly on the boundary covers just one scheduled second.
# Retain the full-run percentile even when a chosen window contains a stall.
ns = 10**9
for offset, count in [(13*ns, 1), (12*ns + 500000000, 2)]:
    worker["ADMISSION"]["clock"] = [[offset, 12], [offset+17, 7]]
    admission_report.verify(worker)
    phase = admission_report.phase_stats(worker)
    assert phase["inside"] == sum(w["late"] for w in worker["windows"][:count])
    assert phase["drift"] == 17 and phase["bracket"] == 12
    assert phase["outside"] == sum(w["late"] for w in worker["windows"][count:])
worker["ADMISSION"]["clock"] = [[60*ns-10, 1], [20, 1]]
assert admission_report.phase_stats(worker)["drift"] == 30
with redirect_stdout(StringIO()):
    reject(admission_report.turnover, handoff)
for invalid in ([[0, 0]], [[0, -1], [1, 1]], [[0, 0], [60*ns, 0]]):
    worker["ADMISSION"]["clock"] = invalid
    reject(admission_report.verify, worker)
del worker["ADMISSION"]["clock"]
for key in ("mtls_submitted", "mtls_handoffs", "mtls_handshake_cpu"):
    saved = worker["info"][key]
    worker["info"][key] += 1
    reject(admission_report.verify, worker)
    worker["info"][key] = saved
    inline["info"][key] = saved
    reject(admission_report.verify, inline)
    del inline["info"][key]

repeat = series("cycle-handoff-repeat")
with redirect_stdout(StringIO()) as table:
    wire_report(repeat, "handoff")
    print()
    admission_report.deadline_sources(handoff, repeat)
assert table.getvalue().strip() in (repo/"docs/admission.md").read_text()
assert len(repeat) == 8 and {r["digest"] for r in repeat} == {expected}
for trial in repeat:
    assert not trial["CAPACITY"]["refused"] and trial["checked"] == 7820
    phase = admission_report.phase_stats(trial)
    assert phase["inside"] + phase["outside"] == sum(w["late"] for w in trial["windows"])
    assert phase["percent"] == 100 * phase["outside"] / 816000
phase_rows = [admission_report.phase_stats(r) for r in repeat]
assert all(x["overlap"] for x in phase_rows)
assert sum(x["inside"] for x in phase_rows) == 25245
assert sum(x["outside"] for x in phase_rows) == 80919
assert sum(x["outside"] > 8160 for x in phase_rows) == 4
assert all(sum(m["expired"] for m in r["model"]) == 486 for r in repeat)
with redirect_stdout(StringIO()):
    reject(lambda rows: admission_report.deadline_sources(handoff, rows), repeat[::-1])
    reject(lambda rows: admission_report.deadline_sources(handoff, rows), handoff)

bursts = series("cycle-burst")
with redirect_stdout(StringIO()) as table:
    wire_report(bursts, "burst")
assert table.getvalue().strip() in (repo/"docs/admission.md").read_text()
assert len(bursts) == 2 and {r["digest"] for r in bursts} == {expected}
for trial in bursts:
    assert not trial["CAPACITY"]["refused"] and trial["checked"] == 7820
    assert sum(len(burst_report.windows(trial, mode)) for mode in ("partial", "auth", None)) == 60
    assert trial["info"]["mtls_limit_refused"] == 384 and trial["info"]["mtls_authenticated"] == 226
    samples = trial["ADMISSION"]["bursts"]
    first = samples[0]
    for obj, key, bad in ((trial["ADMISSION"], "bursts", samples[:-1]),
                          (first, "mode", samples[1]["mode"]), (first["slots"], 1, 31),
                          (first["times"], 2, first["times"][1] + 1),
                          (first["counters"], "limit_refused", 31), (first["reads"], 0, -1),
                          (first["cleaned"], 1, 2**40), (trial["info"], "mtls_abandoned", 0)):
        saved, obj[key] = obj[key], bad
        reject(burst_report.verify, trial)
        obj[key] = saved

native_doc = (repo / "docs/native-tls.md").read_text()
quick = series("cycle-nativecheck")
with redirect_stdout(StringIO()) as table:
    wire_report(quick, "nativecheck")
assert table.getvalue().strip() in native_doc
pilot = json.loads((repo / "docs/results/docker-native-pilot.json").read_text())
events, _, digest = replay(pilot)
assert (pilot["model"], pilot["digest"]) == (events, digest)
assert pilot["case"] == quick[0]["case"] and pilot["info"]["native_mtls"] == 1
assert pilot["LOAD"]["completed"] == 96000 and "reopened" not in pilot and "checked" not in pilot
assert quick[0]["digest"] == quick[1]["digest"] == digest
direct, proxied = quick
for trial, obj, key, wrong in (
    (direct, direct["info"], "native_mtls", 0), (proxied, proxied["info"], "native_mtls", 1),
    (direct, direct, "tls", False), (direct, direct, "proxy_ticks", 1),
    (direct, direct, "route", "peer"), (proxied, proxied["proxy"], "busy", 0)
):
    original, obj[key] = obj[key], wrong
    reject(wire_verify, trial)
    obj[key] = original

native = series("cycle-native")
with redirect_stdout(StringIO()) as table:
    wire_report(native, "native")
assert table.getvalue().strip() in native_doc
reject(lambda rows: wire_report(rows, "native"), native[::-1])
for trial in native:
    assert trial["digest"] == long_runs[0]["digest"] and not trial["CAPACITY"]["refused"]

large = series("cycle-multidrive")
with redirect_stdout(StringIO()) as table:
    wire_report(large, "multidrive")
assert table.getvalue().strip() in native_doc
drive, = large
assert drive["checked"] == 300000 and drive["CAPACITY"]["refused"] == 0
assert sum(e["expired"] for e in drive["model"]) == 17019
assert sum(drive["controller_bytes"]) == 4096 * drive["info"]["pages_written"] == 15961804800
versions = latest(drive["checked"], drive["CAPACITY"]["offered"])
assert hashlib.sha256(b"".join(v.to_bytes(8, "little") for v in versions)).hexdigest() == drive["digest"]
for obj, key, wrong in ((drive["controller_bytes"], 0, 0), (drive["verified_by_owner"], 1, 1),
                        (drive, "reopen_ns", 0), (drive["info"], "pages_written", 4000000)):
    original, obj[key] = obj[key], wrong
    reject(lambda r: verify_drives(r, r["model"]), drive)
    obj[key] = original

captured = series("cycle-ownerwatch")
with redirect_stdout(StringIO()) as table:
    wire_report(captured, "ownerwatch")
assert table.getvalue().strip() in (repo / "docs/owner-watch.md").read_text()
repeat, = captured
assert repeat["digest"] == drive["digest"] and not repeat["CAPACITY"]["refused"]
records = repeat["owner_watch"]
duration = 300_000_000_000 + repeat["LOAD"]["drain_ns"]
reject(lambda r: owner_watch.validate(r, 4, duration), records[::-1])
for field, bad in (("marks", 0), ("last", duration-1), ("first", 1),
                   ("phases", [["A", 0, 7_000_000, 1], ["S", 6_000_000, 13_000_000, 1]]),
                   ("io", [["R", 0, 8_000_000, 1, 7_000_000, 1_000_000]]),
                   ("io", [["W", 0, 8_000_000, 1, 3_000_000, 4_000_000]])):
    before, records[0][field] = records[0][field], bad
    reject(lambda r: owner_watch.validate(r, 4, duration), records)
    records[0][field] = before
reject(wire_verify, dict(repeat, origin=12))
reject(wire_verify, dict(drive, owner_watch=records))
reject(owner_watch.extract_origin, b"WATCH_ORIGIN 1\nWATCH_ORIGIN 2\n")
reject(owner_watch.extract_origin, b"WATCH_ORIGIN -99\n")
owner_watch.check_clock("same", "same", 1, 2, 3)
reject(lambda domain: owner_watch.check_clock("same", domain, 1, 2, 3), "other")
for at in [0, 4]:
    reject(lambda sample: owner_watch.check_clock("same", "same", 1, sample, 3), at)
# Exactly 5 ms in common qualifies. Simultaneous commands share a single
# gap. Gaps of less than 5 ms cannot combine into a positive observation.
q = owner_watch.LIMIT
assert owner_watch.merged([(0, q-1), (q-1, 2*q-2)]) == []
assert owner_watch.merged([(0, q+1), (q, 2*q), (0, q)]) == [(0, 2*q)]
a = dict(phases=[["A", 0, 2*q, 1], ["P", 4*q, 5*q, 0], ["S", 6*q, 7*q, 0]],
         io=[["R", 0, 2*q, 1, 2*q, q]])
b = dict(phases=[["I", q, 3*q, 1], ["A", 4*q, 5*q, 1]], io=[])
examples = [[0, k*q, k*q, k*q+q, 1, 1, 2] for k in (1, 4, 6, 8, 10)]
common, shared, counts = owner_watch.compare([a, b], [(q, 2*q), (8*q, 9*q)], examples, 11*q)
assert common == [(q, 2*q), (4*q, 5*q)] and shared == [(q, 2*q)]
assert list(counts.values()) == [[1, 1, 2, 1]] + [[1, 1, 2, 0]] * 4
assert list(owner_watch.storage_overlap([a, b], examples, 11*q)) == [(1, 2*q, 1, 1), (0, 0, 0, 0)]
assert list(owner_watch.storage_overlap([a, a], examples, 11*q, q)) == [(0, 0, 0, 0)] * 2
assert list(owner_watch.storage_overlap([a, a], examples, 11*q, q+1)) == [(1, 2*q, 1, 1)] * 2

# Compare reconstructed peaks with exhaustive counts on a tiny schedule.
# Include simultaneous replies, a non-divisor rate and a drain past the end.
toy = dict(clients=3, seconds=2, rate=7)
due = [slot*SECOND//7 for slot in range(14)]
finish = [SECOND, SECOND, SECOND, SECOND+1, SECOND+1, SECOND+1, SECOND+2,
          SECOND+3, 2*SECOND, 2*SECOND, 2*SECOND, 2*SECOND+1, 2*SECOND+1, 2*SECOND+1]
observations = [[i, 0, 0, end] for i, end in enumerate(finish)]
boundaries = [dict(second=i, backlog=sum(a < i*SECOND < b for a, b in zip(due, finish))) for i in (1, 2)]
exact = max(sum(a <= t < b for a, b in zip(due, finish)) for t in due)
assert backlog_floor(toy, observations, boundaries)[0] == exact == 7
for bits in range(256):
    subset = [row for i, row in enumerate(observations) if bits & (1 << (i % 8))]
    assert backlog_floor(toy, subset, boundaries)[0] <= exact
assert backlog_floor(toy, [], boundaries)[0] == 4
reject(lambda obs: backlog_floor(toy, obs, boundaries), observations[::-1])
reject(lambda ws: backlog_floor(toy, observations, ws), [dict(second=1, backlog=0)])

# The control keeps the owner running while the RAM target is stopped.
control = json.loads((repo / "docs/results/docker-target-calibration.json").read_text())
target_watch.calibration(control)
sample = control["target_watch"]
reject(target_watch.calibration, dict(control, target_watch=dict(sample, gaps=[])))
for key, wrong in (("visits", 0), ("first", 1), ("last", 1), ("threshold", 5000000),
                   ("cpu", 2), ("gaps", [[0, 1000000, 1], [1, 2000000, 1]])):
    reject(lambda t: target_watch.validate(t, control["duration"]), dict(sample, **{key: wrong}))
# Retain a gap that starts before the schedule, omit one ending before it.
t = target_watch.THRESHOLD
header = target_watch.HEADER.pack(1, t, 1, 9*t, 1000, 2, 0, 1)
data = target_watch.GAP.pack(t, 2*t, 10) + target_watch.GAP.pack(3*t, 5*t, 10)
assert target_watch.decode(header + data, 4*t, 4*t)["gaps"] == [[-t, t, 10]]
overflow = target_watch.HEADER.pack(1, t, 1, 9*t, 1000, 2, 1, 1)
for bad in (header[:4], header, header+data[:-1], header+data+data, overflow+data):
    reject(lambda s: target_watch.decode(s, 4*t, 4*t), bad)
# Count only continuous overlaps, only after send for request attribution.
trace = dict(gaps=[[q, 2*q, 0], [3*q, 3*q+t, 0], [4*q, 4*q+t-1, 0]])
exchanges = [[k, 0, k*q, (k+1)*q, 1, 1, 1] for k in (1, 3, 4)]
common, commands, groups = target_watch.associate(trace, [a, b], exchanges, [(q, 2*q)], 6*q)
assert common == [(q, 2*q)] and commands["At least 5 ms"] == [1, 1, 1]
assert list(groups.values()) == [[1, 1, 1]] * 3
phase = 13*SECOND - q
assert list(target_watch.clock_counts(trace, common, phase, 6*q)) == [
    ("Target", 1, 1, 0), ("All eight threads", 1, 1, 0)]
assert list(target_watch.clock_counts(trace, common, phase-1, 6*q)) == [
    ("Target", 1, 0, 1), ("All eight threads", 1, 0, 1)]

for mode in ("targetwatch", "reportcpu"):
    data = series("cycle-" + mode)
    with redirect_stdout(StringIO()) as table:
        wire_report(data, mode)
    assert table.getvalue().strip() in (repo / "docs/target-watch.md").read_text()
    row, = data
    assert row["digest"] == drive["digest"] and not row["CAPACITY"]["refused"]
    assert row["plan"].get("report_cpu") == (5 if mode == "reportcpu" else None)
    if mode == "reportcpu":
        wrong_plan = dict(row["plan"], report_cpu=row["plan"]["watch_cpu"])
        reject(lambda plan: verify_watch(plan, row["WATCH"], row), wrong_plan)
    original = row.pop("target_watch")
    reject(wire_verify, row)
    reject(wire_verify, dict(repeat, target_watch=original))

# Clock-only controls determine the one-second band before any database
# data is used. A window that merely touches the boundary does not count.
assert {r["phase_ns"] // 10**9 for r in series("clock-control")} == {13}
sample_row = {"windows": [{"second": i + 1, "late": 1} for i in range(60)], "GET": {"samples": 1000},
              "GET_LATE": {"rtt_only": 19, "both": 2},
              "WATCH": {"phase_ns": 0, "exchanges": [[0, 13 * 10**9, 0, 0, 0, 1, 200],
                                                      [1, 14 * 10**9, 0, 0, 0, 2, 100]]}}
assert control_phase(sample_row) == dict(hits=1, other=1, reads=1, wait=200, windows=1, outside=59, rtt_floor=20, percent=5.9)
sample_row["WATCH"]["phase_ns"] = 1
assert control_phase(sample_row)["windows"] == 2
assert control_phase(sample_row)["rtt_floor"] == 19
sample_row["GET_LATE"] = {"rtt_only": 1, "both": 0}
assert control_phase(sample_row)["rtt_floor"] == 0

pulses = series("cycle-pulse")
with redirect_stdout(StringIO()) as table:
    wire_report(pulses, "pulse")
assert table.getvalue().strip() in (repo / "docs/pulse.md").read_text()
reject(lambda rows: wire_report(rows, "pulse"), long_runs)
for trial in pulses:
    p, log = trial["plan"], trial["WATCH"]
    clock = log["observer"]
    # Recheck the two claims about the worst windows and socket coverage
    # directly from the saved schedule, independently of the summary table.
    for minute in range(5):
        windows = trial["windows"][minute * 60:(minute + 1) * 60]
        worst = max(windows, key=lambda w: w["p99_ns"])
        start = (log["phase_ns"] + (worst["second"] - 1) * SECOND) % MINUTE
        assert 12 * SECOND < start < 14 * SECOND
        affected = {slot % p["clients"] for slot, ready, *_ in log["exchanges"]
                    if ready // MINUTE == minute and (log["phase_ns"] + ready) % MINUTE // SECOND == 13}
        assert affected == set(range(p["clients"]))
    phase = control_phase(trial)
    expected = (524, 30110, 21204) if trial["proxy"]["busy"] else (319, 60388, 56167)
    assert (phase["hits"], phase["outside"], phase["rtt_floor"]) == expected
    assert trial["digest"] == long_runs[0]["digest"] and not trial["CAPACITY"]["refused"]
    for obj, key, wrong in ((log, "phase_ns", 60_000_000_000),
                            (log, "threshold_ns", 1_000), (log, "workers", log["workers"][:1]),
                            (clock, "gaps", [[0, 9_000_000], [8_000_000, 17_000_000]]),
                            (clock, "first", 1), (log["workers"][0], "visits", 1)):
        saved, obj[key] = obj[key], wrong
        reject(lambda data: verify_watch(p, data, trial), log)
        obj[key] = saved
    first = log["exchanges"][0]
    for index, wrong in ((0, -1), (1, first[2]+1), (2, first[3]+1), (3, first[1]+4_999_999),
                         (4, 4800000), (5, first[4]+1), (6, 10**18)):
        saved, first[index] = first[index], wrong
        reject(lambda data: verify_watch(p, data, trial), log)
        first[index] = saved
    _, _, shared, groups = analyze(trial)
    assert sum(c["heads"] for c in groups) == len(log["exchanges"])
    assert sum(c["reads"] for c in groups) == sum(e[5] for e in log["exchanges"])
    assert sum(c["wait"] for c in groups) == sum(e[6] for e in log["exchanges"])

# An observer interval can span two worker gaps. Never add two shorter
# pieces to count them as a single pause.
ms = 1_000_000
left = [(0, 20*ms), (30*ms, 42*ms)]
right = [(0, 5*ms), (6*ms, 11*ms), (16*ms, 22*ms), (24*ms, 34*ms)]
assert intersect(left, right) == right[:2] == intersect(right, left)
assert intersect([(0, 10*ms)], [(5*ms + 1, 15*ms)]) == []
for start in range(45):
    for end in range(start, 46):
        assert overlaps([a for a, _ in left], left, start*ms, end*ms) == any(
            min(end*ms, b) - max(start*ms, a) >= 5*ms for a, b in left)

proxies = series("cycle-proxy")
with redirect_stdout(StringIO()) as table:
    wire_report(proxies, "proxy")
assert table.getvalue().strip() in (repo / "docs/proxy.md").read_text()
reject(lambda rows: wire_report(rows, "proxy"), proxies[:-1])
reject(lambda rows: wire_report(rows, "proxy"), list(reversed(proxies)))
two = proxies[3]
worker = two["proxy"]["workers"][1]
for obj, key, wrong in ((two["proxy"], "busy", 0), (two["proxy"], "threads", 1),
                        (worker, "cpu", 3), (worker, "wait_ns", -1),
                        (worker, "slices", 0), (worker, "run_ns", 1),
                        (two, "proxy_ticks", 0)):
    old, obj[key] = obj[key], wrong
    reject(verify_proxy, two)
    obj[key] = old
del two["proxy"]
reject(wire_verify, two)
wire = series("cycle-wire")
with redirect_stdout(StringIO()) as table:
    wire_report(wire)
assert table.getvalue().strip() in (repo / "docs/wire.md").read_text()
reject(wire_report, list(reversed(wire)))
peer = wire[3]
for obj, key, wrong in ((peer, "tls", False), (peer, "route", "direct"),
                        (peer, "proxy_ticks", 0), (peer["backend"], "stot", 20),
                        (peer["backend"], "eresp", 1), (peer["plan"], "rate", 16000),
                        (peer["GET_LATE"], "blocked_ns", 10**18),
                        (peer["GET_LATE"], "rtt_only", 0),
                        (peer["GET_LATE"], "rtt_ns", 0), (peer["windows"][0], "late", 5000)):
    old, obj[key] = obj[key], wrong
    reject(wire_verify, peer)
    obj[key] = old
peer["start_ns"] = 1
reject(wire_verify, peer)
del peer["start_ns"]
peer["windows"][0]["peak_end_ns"] = 42
reject(wire_verify, peer)
del peer["windows"][0]["peak_end_ns"]
peer["windows"][0]["slow_gap"] = 0
reject(wire_verify, peer)

row = series("cycle-trace")[0]
t = row["trace"]
lane = next(l for l in t["lanes"] if l["head"] and l["head"]["io"])
h = lane["head"]
for obj, key, wrong in ((t, "late", 0), (t["stage"], "extra", 0), (t["owner"], "2", 0),
                        (lane, "slot", h["slot"]), (h, "owner", 4), (h["ns"], "blocked", 1),
                        (h["io"], "end", -1), (t["stages"]["PX"], "probe", 1),
                        (row["info"], "ttl_reclaim", 1), (row["info"], "ttl_probes", 1)):
    before, obj[key] = obj[key], wrong
    reject(verify, row)
    obj[key] = before

row = series("cycle-live")[0]
busiest = row["info"]["owners"][2]
assert busiest["expiry_commits"] == 0 and busiest["ring_limit_hits"] > 0
for k in ("ring_limit_hits", "ring_async_commits"):
    before, busiest[k] = busiest[k], 0
    reject(validate, row)
    busiest[k] = before
for k in ("ring_extra_runs", "ring_extra_ns", "ring_extra_max_ns", "ring_extra_ge_250us"):
    before, busiest[k] = busiest[k], 10**18
    reject(validate, row)
    busiest[k] = before

pairs = series("cycle-pair")
with redirect_stdout(StringIO()) as table:
    comparison(pairs)
assert table.getvalue().strip() in (repo / "docs/cycle.md").read_text()
reject(comparison, list(reversed(pairs)))

timed = series("cycle-ttl")
with redirect_stdout(StringIO()) as table:
    report(timed, timed=True)
assert table.getvalue().strip() in (repo / "docs/cycle.md").read_text()
reject(report, timed)
p = timed[0]["info"]["owners"][0]
previous = p["ttl_probe_reads"]
for value in (0, p["probe_reads"] + 1):
    p["ttl_probe_reads"] = value
    reject(validate, timed[0])
p["ttl_probe_reads"] = previous
del p["ttl_probe_reads"]
reject(validate, timed[0])
p["ttl_probe_reads"] = previous

rows = series("cycle")
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/cycle.md").read_text()
reject(report, rows[1:])
r = next(row for row in rows if row["CAPACITY"]["refused"])
m = r["info"]
owner = m["owners"][2]
for item, key in ((r, "checked"), (r["plan"], "churn_ms"), (r["windows"][0], "gets"),
                  (r["CHURN"], "ttl_reads"), (r["CHURN"], "updated_reads"),
                  (r["GET_MISS"], "samples"), (r["GET_HIT_SUM"], "elapsed_ns"),
                  (r["GET_4096"], "samples"), (r["model"][0], "writes"),
                  (m, "storage_refusals"), (m, "commit_generations"), (m, "checkpoints"),
                  (owner, "storage_refusals"), (owner, "joined_sets"), (owner, "saved"),
                  (owner, "expiry_commits"), (owner, "keys")):
    item[key] += 1
    reject(validate, r)
    item[key] -= 1
slot, marker = r["REFUSED_SLOTS"].popitem()
reject(validate, r)
r["REFUSED_SLOTS"]["s1"] = marker  # a GET cannot be refused for capacity
reject(validate, r)
del r["REFUSED_SLOTS"]["s1"]
r["REFUSED_SLOTS"][slot] = marker
r["digest"] = "0"*64
reject(validate, r)
