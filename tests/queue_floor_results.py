# SPDX-License-Identifier: BUSL-1.1
"""Two queued GETs behind one slow SET, including overlapping owner work."""
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
import owner_watch as watch
import queue_floor as floor
import reply_tcp as rt
from pcie_trace import REQUEST
from request_gaps import ROW as GAP
from request_tcp import ROW as CLIENT

ns = 1_000_000
# One occupied lane. Slot 21 starts 1 ms after the initial SET is verified.
# Slot 41 also waits for the 1 ms RTT of the first GET and two dispatch gaps.
count = 41
starts = [i*rt.STEP for i in range(count)]
ends = [t+10_000 for t in starts]
starts[20], starts[40] = 56*ns, 58*ns
ends[0], ends[20], ends[40] = 55*ns, 57*ns, 59*ns
admits, ready, sent = [], [], []
raw = bytearray()
for i, t in enumerate(starts):
    lane, seq = i%20+1, i//20
    if not i:
        # The first 2 ms of service are queued, with concurrent expiry work.
        values = [ns, 3*ns, 4*ns, 5*ns, 6*ns, 52*ns, 54*ns, 54*ns+1]
    elif rt.op(i) == "SET":
        values = [t+j for j in range(1, 9)]
    else:
        values = [t+1, t+2, 0, 0, 0, 0, t+7, t+8]
    owner = 0 if i == 0 else 1
    raw.extend(REQUEST.pack(lane, seq, 2 if rt.op(i) == "SET" else 1,
                            owner, owner, *values, *([0]*6)))
    admits.append(values[0])
    ready.append(values[6])
    sent.append(values[7])
samples = starts, ends, admits, ready, sent
clock = SimpleNamespace(earliest=lambda t: t, latest=lambda t: t)
trace = dict(requests=count, trace_sha256=sha256(raw).hexdigest(), client_during=0, through_next_read=1,
             GET=dict(total=35), SET=dict(total=6), slowest_get=dict(elapsed_ns=ends[40]-40*rt.STEP),
             tail=dict(scheduled=2, prior=2, rtt=0))
peer = CLIENT.pack(*([0]*7))*count
tcp = b"".join(rt.ROW.pack(i+1, 1, 2, 3, 4, int(i in (20, 40)), int(i in (20, 40))) for i in range(count))
gaps = b"".join(GAP.pack(1000, t) for t in ends)
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    (root/"requests.bin").write_bytes(raw)
    with (root/"observers.bin").open("wb") as f:
        f.truncate(watch.recording_size(4, True))
        for owner in range(4):
            f.seek(owner*watch.STRIDE)
            f.write(watch.HEADER.pack(4, owner, 1, 60*ns, 3*int(owner == 0), 0, 5, watch.LIMIT))
            if owner == 0:
                f.write(watch.EVENT.pack(ord("E"), ns, 3*ns, ns, ns, 3*ns))
                for kind in ("D", "W"):
                    f.write(watch.EVENT.pack(ord(kind), 6*ns, 52*ns, 2000, 7*ns, 40000))
    trace["io"], slices, windows = floor.observe(root, min(admits), max(sent))
    floor.verify_io(trace["io"])
    result = floor.analyze(root, samples, clock, tcp, peer, gaps, trace, slices, windows)
assert trace["io"]["descriptor"] == 1
events = [[["B", 1, 15, 12], ["D", 8, 20, 1]],
          [["D", 2, 17, 50000]], [["B", 4, 18, 7]], [["B", 9, 19, 2]]]
assert floor.concurrency(events) == [0, 2, 3, 6, 8]
assert floor.concurrency(events, tight=True)[4] == 0
assert result["SET"]["writes"]["long_tight"] == 2*46*ns*95//100
floor.verify(trace, result)
assert result["prior"] == 55*ns-20*rt.STEP + 57*ns-40*rt.STEP
assert result["elapsed"] == result["prior"] + 4*ns
assert result["SET"]["wait"] == 110*ns-60*rt.STEP
assert result["SET"]["peak"]["followers"] == 2
assert result["SET"]["peak"]["slot"] == 1
assert result["GET"]["peak"]["slot"] == 21
assert result["SET"]["diagnostic"]["changed"] == result["SET"]["wait"]
assert result["SET"]["diagnostic"]["at_floor"] == result["SET"]["wait"]
assert result["SET"]["diagnostic"]["gap"] == 2000
assert result["SET"]["stages"]["descriptor"] == 2*46*ns*95//100
assert result["SET"]["queue"]["expiry"] == result["SET"]["stages"]["queue"] > 0
assert result["GET"]["dispatch"] == result["GET"]["wait"] == ns
for field in ("prior", "dispatch", "elapsed"):
    bad = deepcopy(result)
    bad[field] += 1
    try:
        floor.verify(trace, bad)
    except ValueError:
        continue
    raise AssertionError("unbalanced evidence accepted")
