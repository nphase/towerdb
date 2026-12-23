# SPDX-License-Identifier: BUSL-1.1
"""Per-connection boundaries, including loss between requests and corrupt recordings."""
from collections import Counter
from copy import deepcopy
from random import Random
import json
from pathlib import Path
import sys
import tempfile

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import request_delivery as delivery
import request_tcp as tcp
import queue_overlap as overlap


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid TCP evidence accepted")


# A second implementation samples every integer instant. Include ties,
# partial coverage, nesting, and completions in a different order to issue.
rng = Random(716)
for _ in range(128):
    requests = []
    for i in range(12):
        x = rng.randrange(25)
        requests.append((x, x+rng.randrange(15), rng.randint(0,x), 1+i%2, i))
    maintenance = [(a, a+rng.randrange(10)) for a in range(0,40,10)]
    start = rng.randrange(14)
    stop = start+rng.randrange(20)
    measured = overlap.partition(start, stop, overlap.Intervals(requests), overlap.Intervals(maintenance))
    expected = Counter(samples=1, wait=stop-start)
    passed = set()
    for ns in range(start, stop):
        mask = 4 if any(a <= ns < b for a,b in maintenance) else 0
        for a,b,t,op,num in requests:
            if a <= ns < b:
                mask |= 1 if t <= start else 2
                if t > start:
                    passed.add((num, op))
        expected[overlap.LABELS[mask]] += 1
    expected["with_later"] = int(bool(passed))
    for _,op in passed:
        expected["gets" if op == 1 else "sets"] += 1
    assert measured == expected

client = bytearray(b"clients=20 rate=16000 seconds=1 poll_workers=2 poll_gaps=1\n")
raw = bytearray()
for i in range(16000):
    lane = i%20
    seq = i//20
    op = "SET" if (lane+seq)%20 in (0,7,14) else "GET"
    start = 62500*i
    duration = 600000 if i == 21 else 200000
    end = start+duration
    client.extend(f"CLIENT {lane+1} {seq} {op} {start} {start} {end}\n".encode())
    # Every connection enters the trial with its own count. On lane 2
    # three increments precede request 22, two occur inside the bracket.
    before = lane + (3 if lane == 1 and seq >= 1 else 0) + (2 if lane == 1 and seq >= 2 else 0)
    after = before+(2 if i == 21 else 0)
    raw.extend(tcp.ROW.pack(start, start+10, start+duration//2, end, end+20, before, after))

summary = tcp.verify(client, raw, 22)
event = summary["selected"]
assert summary["first_change"] == event == summary["longest"]["GET"]
assert summary["affected"] == summary["late_write"] == 1
assert summary["between"] == event["between"] == 3
assert summary["during"] == event["during"] == 2
assert event["lane"] == 2 and event["write_done_ns"] == 300000 and event["last_probe_ns"] == 20
assert tcp.verify(client, raw, 23)["selected"]["during"] == 0
reject(tcp.verify, client, raw, 0)
reject(tcp.verify, client, raw, 16001)
reject(tcp.verify, client, raw[:-1])
reject(tcp.verify, client[:client.rfind(b"CLIENT")], raw)
reject(tcp.verify, client.replace(b"CLIENT 2 ", b"CLIENT 3 ", 1), raw)
at = 21*tcp.ROW.size
for field, bad in enumerate((0, 0, 0, 0, 9999999999, 0, 1)):
    columns = list(tcp.ROW.unpack_from(raw, at))
    columns[field] = bad
    damaged = raw.copy()
    tcp.ROW.pack_into(damaged, at, *columns)
    reject(tcp.verify, client, damaged)

with tempfile.TemporaryDirectory() as folder, tempfile.TemporaryFile() as source:
    path = Path(folder)/"trial.tcp"
    source.write(raw)
    source.flush()
    saved = tcp.save(path, source.fileno(), client)
    assert saved == tcp.inspect(path, client)
    try:
        tcp.save(path, source.fileno(), client)
    except FileExistsError:
        pass
    else:
        raise AssertionError("recording overwritten")
    reject(tcp.inspect, path, client+b" ")
    path.write_bytes(path.read_bytes()[:-1])
    reject(tcp.inspect, path, client)
# Server time runs 1000 ns ahead here. The client recorded final TLS
# write completion at 40, poll returned at client time 90, admission 130.
server = (1, 1080, 1090, 1, 1100, 1120, 20, 1, 0, 13, 1120, 1160, 1170, 10, 1, 0, 42, 1170)
sample = (10, 20, 40, 200, 210, 10, 11)


def clock(t):
    return t - 1000


row = delivery.intervals(0, server, sample, 1130, 1150, 1180, clock)
assert row["before_admission_min_ns"] == 120 and row["write_to_poll_min_ns"] == 50
assert row["to_read_ns"] == row["to_admission_ns"] == row["poll_ns"] == 10
assert row["during"] == 1 and row["read_ns"] == 20 and row["readable"] == 1
assert delivery.dominant(row, 200, 150) == "unresolved"
simple = dict(row, rtt_ns=100, write_to_poll_min_ns=0, to_read_ns=0, read_ns=0,
              to_admission_ns=0, admitted_to_ready_ns=0)
assert delivery.dominant(dict(simple, write_to_poll_min_ns=51), 100, 100) == "write_to_poll"
assert delivery.dominant(dict(simple, write_to_poll_min_ns=51, readable=0), 100, 100) == "unresolved"
assert delivery.dominant(dict(simple, to_read_ns=53), 100, 100) == "unresolved"
assert delivery.dominant(dict(simple, read_ns=54), 100, 100) == "poll_to_admission"
assert delivery.dominant(dict(simple, admitted_to_ready_ns=54), 100, 100) == "service"
assert delivery.dominant(simple, 100, 49) == "reply"
assert delivery.dominant(simple, 100, 50) == "unresolved"
reject(delivery.dominant, dict(simple, admitted_to_ready_ns=54), 100, 45)
early_receive = (10, 20, 96, *sample[3:])
assert delivery.intervals(0, server, early_receive, 1130, 1150, 1180, clock)["write_to_poll_min_ns"] == 0
reject(delivery.intervals, 1, server, sample, 1130, 1150, 1180, clock)
reject(delivery.intervals, 0, server, sample, 1110, 1150, 1180, clock)
reject(delivery.intervals, 0, server, sample, 1130, 1150, 1180, lambda t: t)
with tempfile.TemporaryDirectory() as folder:
    path = Path(folder)
    (path/"requests.sockets").write_bytes(delivery.MAGIC+bytes(96))
    reject(delivery.read_recording, path)

results = repo/"docs/results/docker-request-delivery.jsonl"
if results.exists():
    first, both = map(json.loads, results.read_text().splitlines())
    assert not first["server_sockets"] and both["server_sockets"]
    for run in (first, both):
        assert run["fixture"] == "file-nvme-tcp"
        assert run["checked"] == sum(run["verified_by_owner"]) == 58000
        assert run["tcp"]["requests"] == run["LOAD"]["completed"] == 960000
        assert run["LOAD"]["in_window"] < 960000 and run["LOAD"]["drain_ns"] > 0
        assert run["GET"]["samples"] == 816000 and run["SET"]["samples"] == 144000
        assert run["client_retransmits"] > 0 and run["tcp"]["during"] == run["tcp"]["between"] == 0
        assert not run["CAPACITY"]["refused"]
    for op in ("GET", "SET"):
        counts = both["delivery"][op]
        assert counts["total"] == both[op]["samples"] == counts["readable"] >= counts["delayed"]
        assert not counts["delayed_with_change"]
        assert counts["longest"]["slot"] == both["tcp"]["longest"][op]["slot"]
        for record in (counts["longest"], counts["largest_bound"]):
            assert record["lane"] == (record["slot"]-1)%20+1
            assert 0 <= record["write_to_poll_min_ns"] <= record["before_admission_min_ns"] <= record["rtt_ns"]
            stages = record["server_ns"]
            assert sum(stages[k] for k in delivery.STAGES[:10]) == record["admitted_to_ready_ns"]
    gets = both["delivery"]["GET"]
    assert sum(gets["long_rtt"].values()) == 197643 and gets["long_rtt"]["service"] == 115165
    assert gets["delayed"] == 33348 and both["delivery"]["SET"]["delayed"] == 5690
    assert gets["largest_bound"]["write_to_poll_min_ns"] == 126577545
    assert gets["longest"]["server_ns"]["queue"] == 490158500

    # Verify the saved count of GET and SET round trips >= 1 ms.
    trace = dict(client_sha256=both["client_sha256"], trace_sha256=both["delivery"]["trace_sha256"],
                 large=dict(GET=dict(samples=197643), SET=dict(samples=81978)))
    item = dict(row=both, trace=trace)
    detail = dict(both["delivery"], client_sha256=both["client_sha256"], tcp=both["tcp"])
    delivery.verify_pair(item, detail)
    reject(delivery.verify_pair, item, dict(detail, clock_rate_percent=0))
    reject(delivery.verify_pair, item, dict(detail, client_sha256=first["client_sha256"]))
    wrong = deepcopy(detail)
    wrong["GET"]["long_rtt"]["unresolved"] += 1
    reject(delivery.verify_pair, item, wrong)
    wrong = deepcopy(detail)
    wrong["SET"]["longest"]["server_ns"]["queue"] += 1
    reject(delivery.verify_pair, item, wrong)

remote = repo/"docs/results/gce-request-delivery.jsonl"
if remote.exists():
    trials = list(map(json.loads, remote.with_name("gce-delivery-cache.jsonl").read_text().splitlines()))
    socket_runs = list(map(json.loads, remote.read_text().splitlines()))
    traced = [item for item in trials if "trace" in item]
    assert [r["row"]["cache_trial"] for r in traced] == [1,2,5,6]
    assert len({r["server_sha256"] for r in socket_runs}) == 4
    for item, details in zip(traced, socket_runs, strict=True):
        delivery.verify_pair(item, details)
    reject(delivery.verify_pair, traced[0], socket_runs[1])
    activity = list(map(json.loads, remote.with_name("gce-queue-overlap.jsonl").read_text().splitlines()))
    totals = {mib: Counter() for mib in (0,512)}
    for summary, item, detail in zip(activity, traced, socket_runs, strict=True):
        overlap.verify(summary, item, detail)
        totals[item["row"]["info"]["cache_mib"]].update(summary["groups"]["millisecond"])
    cold, hot = totals[0], totals[512]
    assert (cold["samples"],cold["with_later"],cold["sets"]) == (4105,4037,0)
    assert cold["wait"] == 6289753482 and cold["later"] == 542224000
    assert cold["maintenance"]+cold["earlier_maintenance"]+cold["later_maintenance"]+cold["all"] == 3644965731
    assert hot["samples"] == hot["with_later"] == 374 and hot["later"] == hot["sets"] == 0
    assert activity[-1]["groups"]["peak"]["later"] == 1957891
    mismatch = deepcopy(activity[0])
    mismatch["groups"]["GET"]["uncovered"] += 1
    reject(overlap.verify, mismatch, traced[0], socket_runs[0])
    reject(overlap.verify, activity[0], traced[1], socket_runs[1])
    groups = [[d for item,d in zip(traced, socket_runs, strict=True) if item["row"]["info"]["cache_mib"] == mib]
              for mib in (0,512)]
    totals = [[sum(d["GET"]["long_rtt"][k] for d in subset) for k in delivery.STEPS] for subset in groups]
    assert totals == [[163,0,4029,118,135], [65,0,2,93,55]]
    assert sum(d["tcp"]["during"] + d["tcp"]["between"] for d in socket_runs) == 1
    get = socket_runs[0]["GET"]["largest_bound"]
    put = socket_runs[0]["SET"]["longest"]
    assert (get["slot"], put["slot"], get["during"], put["during"]) == (316030,316034,0,1)
    assert get["origin"] == put["origin"] and get["owner"] == put["owner"] == 3
    assert put["start_ns"]-get["start_ns"] == 249854
    assert put["poll_return_ns"]-get["poll_return_ns"] == 8221
    peak = socket_runs[-1]["peak"]
    chain = peak["chain"]
    assert (len(chain),chain[0]["slot"],chain[-1]["slot"]) == (17,944401,944721)
    assert not any(r["during"] for r in chain)
    assert sum(r["server_ns"]["queue"] for r in chain[:-1]) == 22897428
    assert [delivery.replay_queue(peak, k) for k in (0,50,95)] == [17127726,5071920,446532]
    reject(delivery.replay_queue, peak, 101)
    broken = deepcopy(socket_runs[-1])
    del broken["peak"]["chain"][4]
    reject(delivery.verify_pair, traced[-1], broken)
    runs = [t["row"] for t in trials]
    assert sum(r["SIZ"]["p99_ns"] >= 250000 for r in runs) == 7
    assert all(r["SIZ"]["8192_p99_ns"] >= 250000 and r["GET"]["rtt_p99_ns"] >= 250000 for r in runs)
    assert max(r["GET"]["max_ns"] for r in runs) == 17127726
    for mib, late, pages in ((0,3134271,12411816), (512,134363,0)):
        group = [r for r in runs if r["info"]["cache_mib"] == mib]
        assert len(group) == 4 and sum(r["info"]["trial_pages_read"] for r in group) == pages
        assert sum(w["late"] for r in group for w in r["windows"]) == late
    for i in range(0,8,2):
        uncached, cached = sorted(runs[i:i+2], key=lambda x: x["info"]["cache_mib"])
        assert uncached["GET"]["p99_ns"] > cached["GET"]["p99_ns"]

print("Verified per-socket retransmission brackets, idle gaps, arrival bounds and corruption rejection")
