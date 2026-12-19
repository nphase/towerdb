# SPDX-License-Identifier: BUSL-1.1
"""Check read path accounting, repeated controls, and the worst observed dependency chains."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import json
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from cache_paths import ReadPaths, path, report, verify_paths
from pcie_tail import bound
import slow_chain


def reject(fn, *args):
    with redirect_stdout(StringIO()):
        try:
            fn(*args)
        except ValueError:
            return
    raise AssertionError("incorrect timing accepted")


assert path(4, 0) == "cached" and path(1, 0) == "unplanned" and path(1, 1) == "storage"
for op in (0, 2, 3, 5):
    reject(path, op, 0)
reject(path, 4, 1)
sample = ReadPaths()
for elapsed, rtt, wait in ((249999, 100000, 1), (250000, 100000, 1),
                           (250001, 100000, 1), (250000, 250000, 0),
                           (500000, 250000, 250000), (250001, 1, 250000)):
    sample.add("cached", 1, elapsed, rtt, 0, 0, wait, 0)
s = sample.summary()["cached"]
assert (s["late"], s["combined"], s["dispatch_only"], s["rtt_only"], s["both"], s["tipped"]) == (5, 2, 1, 1, 1, 2)
reject(sample.add, "cached", 0, 299998, 250000, 0, 1, 0, 0)
reject(sample.add, "storage", 0, 250000, 200000, 0, 10, 50001, 0)

# The first RTT begins before the slow read is due. Only its last 20 ns
# are charged. The second exchange begins after a 7 ns client gap.
parts = [dict(sent=-10, end=20, op="cached"), dict(sent=27, end=42, op="SET"),
         dict(sent=45, end=56, op="unplanned")]
assert slow_chain.breakdown(parts) == dict(SET=15, cached=20, storage=0, inline=0,
                                         unplanned=0, gaps=7, dispatch=3, rtt=11)
reject(slow_chain.breakdown, [parts[0], dict(parts[1], sent=19), parts[2]])
owners = [dict(phases=[("I", j, 5_000_003+j, 0)]) for j in range(4)]
assert slow_chain.shared(owners, 6_000_000) == [(3, 5_000_003)]
owners[-1]["phases"] = [("I", 4, 5_000_004, 0)]
assert not slow_chain.shared(owners, 6_000_000)

base = repo/"docs/results"
incident = json.loads((base/"gce-pcie-failure.json").read_text())
assert bound(incident)[0] == slow_chain.FLOOR
local = slow_chain.read(base/"docker-cache-paths.jsonl")
reject(report, local[::-1])
reject(report, local[:-1])
with redirect_stdout(StringIO()) as table:
    report(local)
text = (repo/"docs/stall-chains.md").read_text()
assert table.getvalue().strip() in text
for item in local:
    if "trace" not in item:
        continue
    r, t = item["row"], item["trace"]
    reject(verify_paths, r, {k: v for k, v in t.items() if k != "paths"})
    for field in ("late", "tipped", "blocked_ns", "later_ns", "combined", "rtt_ns", "dispatch_ns"):
        changed = deepcopy(t)
        changed["paths"]["cached"][field] += 1 if field != "tipped" else 816000
        reject(verify_paths, r, changed)
    changed = deepcopy(t)
    changed["paths"]["unplanned"]["owners"][0] += 1
    changed["paths"]["cached"]["owners"][0] -= 1
    reject(verify_paths, r, changed)
    changed = deepcopy(t)
    changed["paths"]["cached"]["p99"]["data"] = 1
    reject(verify_paths, r, changed)
    reject(verify_paths, dict(r, cache_trial=1), t)


def compare(file, inputs, count):
    results = slow_chain.read(base/file)
    pairs = [i for i in inputs if "trace" in i]
    assert len(results) == len(pairs) == count
    with redirect_stdout(StringIO()) as table:
        slow_chain.report(results, pairs)
    assert table.getvalue().strip() in text
    reject(slow_chain.report, results[::-1], pairs)
    reject(slow_chain.report, results[:-1], pairs)
    for result, item in zip(results, pairs, strict=True):
        for key in ("trace_sha256", "client_sha256", "observer_sha256"):
            reject(slow_chain.verify, dict(result, **{key: "bad"}), item)
        for key in ("slot", "owner", "end"):
            changed = deepcopy(result)
            changed["chain"][-1][key] += 960000 if key == "slot" else 1
            reject(slow_chain.verify, changed, item)
    return results


remote = [i for name in ("gce-pcie-maintenance", "gce-pcie-commands", "gce-rotation", "gce-cache")
          for i in slow_chain.read(base/(name+".jsonl"))]
cloud = compare("gce-stall-chains.jsonl", remote, 14)
debug = compare("docker-stall-chains.jsonl", local, 2)
first = debug[0]
assert len(first["chain"]) == 13 and first["chain"][-1]["op"] == "cached"
assert first["chain"][0]["op"] == "cached" and first["chain"][0]["spans"][5] == 0
assert first["chain"][-1]["end"] == 55_494_520 and first["above"]["reads"] == 45
assert first["above"]["lanes"] == 9
assert first["above"]["dominated"] == 42
window = local[0]["row"]["windows"][41]
assert window["backlog"] == 0 and window["p99_ns"] == 41222143
assert first["shared_ns"] == [14_492_708] and first["chain"][0]["common_ns"] == 14_492_708
assert all(not c["shared_ns"] and not c["above"]["reads"] for c in cloud)
singles = [c["chain"][-1] for c in cloud if len(c["chain"]) == 1]
assert len(singles) == 7 and all(sum(e["spans"]) < 212000 for e in singles)
assert all(any(e["op"] == "SET" for e in c["chain"][:-1]) for c in cloud if len(c["chain"]) > 1)
cold = [p for c in cloud if c["cache_trial"] not in (2, 5) for p in c["maxima"]]
hot = [p for c in cloud if c["cache_trial"] in (2, 5) for p in c["maxima"]]
assert len(cold) == 720 and all(rtt >= 1000000 for _, rtt, _, _ in cold)
assert sum(server*2 > rtt for _, rtt, server, _ in cold) == 688
assert sum(server < 250000 and gap < 250000 for _, _, server, gap in cold) == 21
assert len(hot) == 120
long = [p for p in hot if p[1] >= 1000000]
assert len(long) == 23 and max(p[2] for p in long) == 119393 and max(p[3] for p in long) == 100050
assert min(rtt-server for _, rtt, server, _ in long) == 918797
for index in (0, 1, 3):
    bad = deepcopy(cloud[0])
    bad["maxima"][0][index] += 16000
    reject(slow_chain.verify, bad, next(i for i in remote if "trace" in i))

# In client ns, A starts at 0, is admitted at 5, is ready at 15,
# and finishes at 20. B starts at 100 and finishes at 300.
peak = (20, 200, 10, 1)
for admit in range(100, 291):
    ref = (20, 100, admit-5, admit+10-15)
    for pct in (0, 1, 5, 10):
        left, right = slow_chain.outside_bounds(peak, ref, pct)
        assert 0 <= left <= admit-100 and 0 <= right <= 290-admit
# A server send may return after receipt. The lower bound must stay zero.
assert slow_chain.outside_bounds((20, 200, 205, 1), (20, 100, 95, 290), 0) == (0, 0)
reject(slow_chain.outside_bounds, peak, (20, 10, 95, 95), 1)
reject(slow_chain.outside_bounds, peak, (20, 100, 120, 80), 1)
reject(slow_chain.outside_bounds, peak, (20, 100, 95, 95), -1)
cached = [r for r in cloud if r["cache_trial"] in (2, 5)]
for tolerance in (1, 5, 10):
    assert slow_chain.allocation(cached, tolerance) == [15, 7, 1]
for r, expected in zip(cached, [(5274608, 0), (0, 3043761)], strict=True):
    peak, ref = max(zip(r["maxima"], r["references"], strict=True), key=lambda x: x[0][1])
    assert slow_chain.outside_bounds(peak, ref, 5) == expected

# Test the direct contribution of a single interval without a reply.
# Enumerate the absolute schedule and clip waiting intervals, independent
# of the phase arithmetic in the bound. A pause can start after several
# requests are already queued and can end between two scheduled slots.
from cycle_ledger import requests
from pcie_tail import one_pause, pause_limits, pause_report

limits = pause_limits(incident)
assert [g["seconds"] for g in limits] == [[2], [11], [21], [30, 31], [40], [49], [58, 59]]
assert sum(g["wait"] for g in limits) == 1_183_425_783_497
assert sum(g["direct"] for g in limits) == 349_568_480_460
assert sum(g["reads"] for g in limits) == 4460
assert bound(incident)[2] - sum(g["reads"] for g in limits) == 2473
reject(pause_limits, dict(incident, plan=dict(incident["plan"], clients=60)))
reject(pause_limits, dict(incident, plan=dict(incident["plan"], key_lanes=20)))
reject(one_pause, 100, 101, 80)
assert one_pause(1_250_000, 1_250_000, 800) == (1_250_000, 1)
with redirect_stdout(StringIO()) as table:
    pause_report(incident)
assert table.getvalue().strip() in (repo/"docs/remote-ssd.md").read_text()
slots = list(requests(58000, 16000))
for group in limits:
    peak = group["longest"]
    floor = slow_chain.FLOOR
    cap_ns, cap_count = one_pause(peak, floor, 800)
    possible = []
    for lane in range(20):
        times = [s*62500 for s in range(lane, len(slots), 20) if not slots[s][1]]
        origin = times[0]
        for debt in (0, 3_900_000, 36_000_000):
            begin, end = origin+debt, origin+peak
            waited = [max(0, end-max(t, begin)) for t in times if t < end]
            possible.append((sum(waited), sum(5*w >= 4*floor for w in waited)))
    assert max(n for n, _ in possible) == cap_ns
    assert max(k for _, k in possible) == cap_count

# Strict endpoint boundaries. At tolerance 5%, a 1125 us pre-admission
# interval can include a full sibling exchange plus two partial ones.
def peer_case():
    peak = [40, 1_500_000, 10_000, 1]
    ref = [50_000, 1_250_000, 2_500_000, 2_500_000]
    selection = dict(maxima=[peak], references=[ref])
    (slot, direction, length), = slow_chain.peer_windows(selection)
    assert (slot, direction, length) == (40, "before", 1_125_000)
    lo, hi = 2_500_000, 3_625_000
    client = (f"CLIENT 1 0 SET 0 0 1\nCLIENT 1 1 GET 0 1250000 1300000\n"
              f"CLIENT 1 2 GET 0 {lo} 4000000\n"
              f"CLIENT 2 0 GET 0 {lo} {lo+5}\n"
              f"CLIENT 3 0 GET 0 {lo+7} {hi}\n"
              f"CLIENT 4 0 GET 0 {lo+3} {hi-4}\n").encode()
    records = []
    begin = hi-length*100//105
    for at in (begin, begin+10, hi):
        rec = [0]*19
        rec[5], rec[12] = at, at+5
        records.append(rec)
    raw = b"".join(slow_chain.REQUEST.pack(*x) for x in records)
    actual, = slow_chain.peer_progress(selection, client, raw, {slot: records[-1]})
    assert actual == dict(slot=40, direction="before", length=length, issued=2,
                          finished=2, complete=1, admissions=1, sends=2)


peer_case()
observations = [p for r in cached for p in r["peers"]]
assert len(observations) == 22 and min(p["issued"] for p in observations) > 0
assert sum(not p["finished"] for p in observations) == 8
assert sum(not (p["admissions"] or p["sends"]) for p in observations) == 1
for r, expected in zip(cached, [(835228, 5274608, 80, 79, 19, 77, 76),
                               (133232, 3043761, 44, 45, 18, 43, 41)], strict=True):
    longest = max(r["peers"], key=lambda p: p["length"])
    assert tuple(longest[k] for k in ("slot", "length", "issued", "finished",
                                      "complete", "admissions", "sends")) == expected
    item = next(i for i in remote if i["row"]["case"] == r["case"])
    for k, v in (("slot", 1), ("length", 0), ("complete", 20), ("sends", -1)):
        bad = deepcopy(r)
        bad["peers"][0][k] = v
        reject(slow_chain.verify, bad, item)
    reject(slow_chain.verify, dict(r, peers=r["peers"][:-1]), item)
