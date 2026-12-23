# SPDX-License-Identifier: BUSL-1.1
"""Exercise probe brackets, queue boundaries, digest binding and archived restarts."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sys
import tempfile

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from cycle_ledger import layout, requests
import reply_tcp as rt


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError(f"invalid evidence accepted by {fn.__name__}")


# Counters are per socket and can start above zero. An adjacent row is
# another connection. The following sample for lane 1 is 20 slots away.
tcp = bytearray(40*rt.ROW.size)
for i in range(40):
    t = 100 if i < 20 else 200
    n = 13 if i == 0 else 18 if i == 20 else 71
    rt.ROW.pack_into(tcp, i*rt.ROW.size, i+1, t, t+1, t+20, t+23, n, n+(2 if i == 0 else 0))


def bounds(i, raw):
    t = 100 if i < 20 else 200
    s = [i+1]+[0]*9+[t-1, t+24, t+25]
    return rt.window(i, raw, s, t+5, t+18, t+26)


assert bounds(0, tcp) == dict(before_send=2, through_next_read=3, read_probe_ns=1, send_probe_ns=3)
assert bounds(1, tcp)["through_next_read"] == 0
assert bounds(20, tcp)["through_next_read"] is None
for j, field, value in ((0, 0, 2), (0, 2, 106), (0, 4, 125), (0, 6, 12),
                        (20, 0, 22), (20, 1, 125), (20, 5, 14)):
    bad = tcp.copy()
    values = list(rt.ROW.unpack_from(tcp, j*rt.ROW.size))
    values[field] = value
    rt.ROW.pack_into(bad, j*rt.ROW.size, *values)
    reject(bounds, 0, bad)

with tempfile.TemporaryDirectory() as name:
    path = Path(name)
    data = path/"requests.reply-tcp"
    sibling = path/"requests.sockets"
    sibling.write_bytes(b"recording")
    header = rt.MAGIC + sha256(sibling.read_bytes()).digest() + sha256(tcp).digest()
    data.write_bytes(header+tcp)
    assert rt.read_recording(path, 40) == tcp
    for damaged in (tcp[:-1], tcp+b"X", tcp[::-1]):
        data.write_bytes(header+damaged)
        reject(rt.read_recording, path, 40)
    data.write_bytes(header+tcp)
    sibling.write_bytes(b"other")
    reject(rt.read_recording, path, 40)

ends = [j*rt.STEP+200 for j in range(60)]
assert rt.peak_get(ends) == (1, 1)
ends[0], ends[20], ends[40] = 20*rt.STEP+1, 40*rt.STEP+1, 61*rt.STEP
assert rt.peak_get(ends) == (0, 40)
ends[20] -= 1
assert rt.peak_get(ends) == (40, 40)
assert rt.followers(0, rt.FLOOR+20*rt.STEP-1, 60) == 0
assert rt.followers(0, rt.FLOOR+20*rt.STEP, 60) == 1
assert rt.followers(0, rt.FLOOR+60*rt.STEP, 40) == 1

sample = dict(slot=1, before_send=2, through_next_read=3, client=0,
              read_probe_ns=1, send_probe_ns=3, rtt_ns=1000)
summary = dict(first_changes=[sample], change_slots=1, before_send=2,
               through_next_read=3, client_during=0)
rt.verify_changes(summary, 40)
for field, value in (("slot", 21), ("through_next_read", 2), ("client", -1), ("read_probe_ns", -1)):
    reject(rt.verify_changes, dict(summary, first_changes=[dict(sample, **{field: value})]), 40)
reject(rt.verify_changes, dict(summary, first_changes=[]), 40)
reject(rt.verify_changes, dict(summary, change_slots=2, first_changes=[sample, sample]), 40)

# With 5% clock allowance, 101 ns rounds up to 107 ns. A residual
# exactly on the 250 us deadline still misses. The last sample is open.
bounds_at_limit = dict.fromkeys(rt.OUTSIDE, 0)
for ns, quiet, gap in ((250107, True, 1), (250108, True, 1),
                       (250109, False, 1), (250109, True, 50000)):
    rt.outside_counts(bounds_at_limit, ns, 1, 100, 101, 101, quiet, gap)
assert [bounds_at_limit[k] for k in rt.OUTSIDE] == [4, 4, 3, 3, 2, 1, 0]
reject(rt.outside_counts, bounds_at_limit, 250107, 1, 110, 100, 101, True, 1)

archive = repo/"docs/results/docker-reply-tcp.jsonl"
if archive.exists():
    versions = [0]*800
    for j, (k, write) in enumerate(requests(800, 16000)):
        if write:
            versions[k] = j+1
    digest = sha256(b"".join(v.to_bytes(8, "little") for v in versions)).hexdigest()
    trials = [json.loads(line) for line in archive.read_text().splitlines()]
    assert len({x["trace"]["client_sha256"] for x in trials}) == len(trials) == 2
    for item in trials:
        row, report = item["row"], item["trace"]
        rt.verify(row, report)
        assert row["checked"] == [layout(800).count(i) for i in range(4)]
        assert row["digest"] == digest
        for section, field in (("slowest_get", "elapsed_ns"), ("first", "prior_ns"),
                               ("GET", "late_rtt"), ("longest_rtt_get", "followers_at_floor"),
                               ("longest_rtt_set", "gap_ns"), ("GET", "open_ends")):
            bad = deepcopy(report)
            bad[section][field] = -1
            reject(rt.verify, row, bad)
        bad = deepcopy(report)
        bad["outside"]["8192"]["tight"] = bad["outside"]["8192"]["unchanged"]+1
        reject(rt.verify, row, bad)
        reject(rt.verify, row, dict(report, tail=dict(report["tail"], lanes=21)))
        reject(rt.verify, row, dict(report, first_changes=[sample]))
        reject(rt.verify, row, dict(report, open_ends=19))
        reject(rt.verify, row, dict(report, trace_sha256="bad"))
