# SPDX-License-Identifier: BUSL-1.1
"""Per-connection boundaries, including loss between requests and corrupt recordings."""
import json
from pathlib import Path
import sys
import tempfile

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import request_delivery as delivery
import request_tcp as tcp


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid TCP evidence accepted")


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
overlap = (10, 20, 96, *sample[3:])
assert delivery.intervals(0, server, overlap, 1130, 1150, 1180, clock)["write_to_poll_min_ns"] == 0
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
    assert gets["delayed"] == 33348 and both["delivery"]["SET"]["delayed"] == 5690
    assert gets["largest_bound"]["write_to_poll_min_ns"] == 126577545
    assert gets["longest"]["server_ns"]["queue"] == 490158500

print("Verified per-socket retransmission brackets, idle gaps, arrival bounds and corruption rejection")
