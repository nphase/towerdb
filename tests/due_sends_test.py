# SPDX-License-Identifier: BUSL-1.1
"""Reject impossible send priority counts and check both sides of a socket visit."""
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from due_sends_report import SSD_FLOOR, Progress, after_send, rejected, report, table
from live_capture import Row
from stream_check import check_send_policy, fields, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent priority evidence")


base = root/"docs/results/reclaim-reads"
failed = base/"due-timeout"
pair = report(failed, "GT")
doc = (root/"docs/due-sends.md").read_text()
assert "\n".join(table(pair)) in doc
assert all(t["sets"] == 5400 and t["keys"] == 16000 and t["missed"] == 16 for t in pair)
assert "moved" not in pair[0] and pair[1]["moved"] == dict(turns=2116, doubles=457, gets=2248, sets=325)
reject(report, failed, "GF")

source = (failed/"2-T/stream.txt").read_text()
plan = fields(source.splitlines()[0].split())
for change in (dict(poll_workers=1), dict(clients=40), dict(prepare_depth=15),
               dict(live_format=3), dict(owner_sockets=1), dict(due_sends=1)):
    reject(check_send_policy, dict(plan, **change))
line, = [s for s in source.splitlines() if s.startswith("DUE_SENDS ")]
with TemporaryDirectory() as tmp:
    log = Path(tmp)/"stream.txt"
    log.write_text(source.replace("prepare_depth=16", "prepare_depth=15", 1))
    try:
        verify(log)
    except ValueError as exc:
        assert "invalid value preparation" in str(exc), exc
    else:
        raise AssertionError("accepted malformed preparation with send priority")
    for old, new in [(" due_sends=2", ""), (line+"\n", ""), (line, line+"\n"+line),
                     ("gets0=1123", "gets0=1122"), ("turns1=1060", "turns1=1060 turns1=1060"),
                     ("sets1=158", "sets2=158"), ("doubles0=234", "doubles0=-1"),
                     # Preserve the sum but exceed one worker's scheduled mix or cap.
                     (line, line.replace("turns0=1056 doubles0=234", "turns0=644 doubles0=646")),
                     (line, line.replace("turns0=1056", "turns0=3590").replace("sets0=167", "sets0=2701")),
                     (line, line.replace("turns0=1056", "turns0=21234").replace("gets0=1123", "gets0=21301"))]:
        assert old in source
        log.write_text(source.replace(old, new, 1))
        reject(verify, log)
    # Both workers can legitimately complete without ever reordering.
    log.write_text(source.replace(line, "DUE_SENDS " + " ".join(f"{k}=0" for k in fields(line.split()[1:]))))
    assert not any(verify(log)["due_sends"].values())

progress = Progress(10000)
get = Row(0, 1, 0, 0, 50000, 0, 300000, 301000, 620000, 3,
          301000, 551000, 551000, 620000, 0, 0)
progress.observe(get, None, dict(data=100))
# Gap of the same length, but before completion of the request write.
put = get._replace(slot=1, get=0, written=600000)
progress.observe(put, None, {})
assert progress.totals() == dict(gets=1, sets=1, ready=1, ready_ns=250000, blocked=0,
                                 get_ns=319000, set_ns=20000, get_gaps=1, set_gaps=0,
                                 long=0, inherited=0, reads=0)
reject(progress.observe, get._replace(written=400000), None, {})

# The second exchange bounds the first server send despite unrelated
# clock origins. It can also occupy the waiting socket's worker.
request = get._replace(sent=10000, written=20000, finish=1300000, away_start=50000,
                       away_end=1270000, inside_start=1270000, inside_end=1300000)
other = put._replace(slot=2, sent=600000, written=910000, finish=1000000, away_start=910000,
                     away_end=990000, inside_start=600000, inside_end=910000)


def server(admit, ready, sent):
    return SimpleNamespace(admitted=10**12+admit, ready=10**12+ready, sent=10**12+sent)


bounded = server(20000, 40000, 200000)
anchor = server(920000, 975000, 980000)
same = after_send([(request, bounded), (other, anchor)])
assert same["get"] == dict(samples=1, ready=1, sent=1, gap=1, busy=1, first=1, retry=0)
assert same["set"] == dict(samples=1, ready=0, sent=0, gap=0, busy=0, first=0, retry=0)
separate = after_send([(request, bounded), (other._replace(slot=3), anchor)])
assert separate["get"] == dict(samples=1, ready=1, sent=1, gap=1, busy=0, first=0, retry=0)
retry = after_send([(request, bounded), (other._replace(sent=590000), anchor)])
assert retry["get"]["busy"] == retry["get"]["retry"] == 1 and retry["get"]["first"] == 0
# Without the anchor we cannot prove a delay, even for the same client gap.
assert after_send([(request, bounded)])["get"]["gap"] == 0
# The server may return from send after the client has read the bytes.
later = after_send([(request, server(20000, 40000, 1550000)), (other, anchor)])
assert later["get"] == dict(samples=1, ready=1, sent=0, gap=0, busy=0, first=0, retry=0)
reject(after_send, [(request, server(20000, 1800000, 1800000)), (other, anchor)])


def check_pilot(trials, order="GTTGTGGT", *, full=False):
    assert "\n".join(table(trials)) in doc
    assert [r["trial"] for r in trials] == [f"{i}-{mode}" for i, mode in enumerate(order, 1)]
    for r in trials:
        assert ("moved" in r) == r["trial"].endswith("-T")
        if "moved" in r:
            moved = r["moved"]
            assert moved["gets"] + moved["sets"] == moved["turns"] + moved["doubles"] > 0
        assert r["sets"] == 5400 and r["keys"] == 16000
        assert 0 <= r["missed"] <= 16
        assert ("after_send" in r) == ("progress" in r) == (r["trial"][0] in "3478")
        if "progress" not in r:
            continue
        for op, expected in (("get", 42600 if full else 17100), ("set", 5400 if full else 900)):
            counts = r["after_send"][op]
            p = r["progress"]
            assert expected == p[op+"s"] == counts["samples"]
            assert expected >= counts["ready"] >= counts["sent"] >= counts["gap"]
            assert p[op+"_gaps"] >= counts["gap"] >= counts["busy"] >= counts["first"]
            assert counts["retry"] <= counts["busy"]
        assert p["inherited"] <= p["long"] <= r["late"] and p["reads"] <= p["long"]
    return {r["trial"]: (r["rejection"]["reply_ns"], r["rejection"]["rpc_ns"])
            for r in trials if "rejection" in r}


a, b = base/"due-boundary", base/"due-repeat"
reject(report, a, "GTTGTGGT")
reject(report, b, "GTTGTGGT")
reject(rejected, a, "GT")
first, second = rejected(a, "GTTGTGGT"), rejected(b, "GTTGTGGT")
assert all(r["missed"] == 16 for r in first+second)
assert check_pilot(first) == {"1-G": (0, 264429005), "7-G": (6809750, 0)}
assert check_pilot(second) == {"1-G": (409141375, 328907922), "7-G": (283696167, 0)}
captured = [r for r in first+second if "progress" in r]
assert sum(r["late"] for r in first+second) == 371792
assert sum(r["moved"][k] for r in first+second if "moved" in r for k in ("gets", "sets")) == 58740
assert [sum(r["progress"][k] for r in captured) for k in ("long", "inherited", "reads")] == [10841, 10332, 56]
assert [sum(r["after_send"]["get"][k] for r in captured)
        for k in ("sent", "gap", "busy", "first", "retry")] == [8291, 5390, 4285, 490, 3833]

reverse = base/"due-reverse"
opposite = report(reverse, "TGGTGTTG")
assert not check_pilot(opposite, "TGGTGTTG")
reject(rejected, reverse, "TGGTGTTG")
for i in range(0, 8, 2):
    g, t = sorted(opposite[i:i+2], key=lambda r: "moved" in r)
    assert all(t[k] < g[k] for k in ("late", "p99_ms", "set_p99_ms"))
for mode, late, missed in [("G", 7251, 26), ("T", 2295, 19)]:
    group = [r for r in opposite if r["trial"].endswith(mode)]
    assert sum(r["late"] for r in group) == late and sum(r["missed"] for r in group) == missed
assert [sum(r["moved"][k] for r in opposite if "moved" in r) for k in ("gets", "sets")] == [325, 55]
assert [r["trial"] for r in opposite if r["p99_ms"] < .25] == ["1-T"]
longest = {}
for r in opposite:
    log = reverse/r["trial"]/"stream.txt"
    windows = [fields(line.split()[1:]) for line in log.read_text().splitlines() if line.startswith("WINDOW ")]
    if "progress" in r:
        assert not r["progress"]["long"]
    for w in windows:
        if w["max_ns"] >= SSD_FLOOR:
            longest.setdefault(r["trial"], []).append(w["second"])
assert longest == {"3-G": [1], "5-G": [13, 14], "8-G": [5]}

complete = base/"due-full"
reject(report, complete, "GTTGTGGT")
whole = rejected(complete, "GTTGTGGT")
assert check_pilot(whole, full=True) == {"1-G": (15365584, 0)}
recordings = [r for r in whole if "progress" in r]
assert [r["queues"]["heads"] for r in recordings] == [40, 20, 0, 0]
assert [sum(r["queues"][op] for r in recordings) for op in ("gets", "sets")] == [4169, 1140]
assert [sum(r["progress"][k] for r in recordings)
        for k in ("long", "inherited", "reads")] == [5309, 5251, 45]
for r in recordings:
    replay = r["replay"]
    assert replay["actual"]["p99"]/1e6 == r["p99_ms"] and replay["actual"]["late"] == r["late"]
    assert replay["actual"]["long"] == r["progress"]["long"]
    assert all(0 <= c["long"] <= c["late"] <= r["late"] for c in replay.values())
slowest = recordings[0]
assert slowest["queues"]["peak"]["data"] == slowest["queues"]["peak"]["gaps"] == 114026833
assert slowest["replay"]["dispatch"]["p99"] < 250000 < slowest["replay"]["rtt"]["p99"]
