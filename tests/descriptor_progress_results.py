# SPDX-License-Identifier: BUSL-1.1
"""Bound read completions by issue and observation, including concurrent owner activity."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from descriptor_progress import IMPACT, groups, load, measure, report, sources, table, verify


def select(intervals):
    return groups({"commands": [dict(intervals=events) for events in intervals]})


# Starts 250 us apart, callbacks strictly less than 50 us apart.
inputs = [[(0, 1000000)], [(250000, 1049999)], [(100000, 1000000)], [(150000, 1000001)]]
g, = select(inputs)
assert not select([inputs[0], [(250000, 1050000)], *inputs[2:]])
assert not select([inputs[0], [(249999, 1049999)], *inputs[2:]])
assert not select([inputs[0], [(1000000, 1250000)], *inputs[2:]])
assert not select([inputs[0], inputs[1]+inputs[2], inputs[3], []])
# A chain of overlaps is insufficient, as is a fifth command in a component.
assert not select([[(i*200000, i*200000+300000)] for i in range(4)])
assert not select([inputs[0]+[(1000000, 1300000)], *inputs[1:]])

d = dict(reads=[[1, 0, 250000, 300000], [2, 1, 320000, 450000],
                [3, 2, 600000, 650000], [4, 3, 710000, 800000]],
         writes=[[1, 8, 1, 2, 100001], [1, 10, 0, 2, 100001], [2, 9, 1, 3, 150001]],
         details=[["previous", 49_999]]*4)
m = measure(g, d)
assert m["middle"] == 2 and m["inside"] == m["shared"] == 3 and m["same"] == 1
assert m["publishers"] == 1 and m["frequent"] and 2*m["gap"] < m["first"]
d["details"][0] = ["previous", 50000]
d["reads"] = []
assert measure(g, d)["gap"] == 1000000 and not measure(g, d)["frequent"]

folder = repo/"docs/results"
rows = json.loads((folder/"gce-descriptor-progress.json").read_text())
cases = report(rows)
assert [c["count"] for c in cases] == [1142, 1151, 162, 0, 0, 142, 0, 0, 0, 0]
assert "\n".join(table(cases)) in (repo/"docs/descriptor-progress.md").read_text()
for field, total in dict(middle=2597, continuous=2597, cleaner=1650, expiry=55, frequent=2560,
                         same=2593, reads=66681, write=2339, all_three=370, overlap=2545,
                         inside=26017, every=1521, queues=18857, wait=38556717940,
                         saved=33979787913, cleaner_first_wait=23692916637, cleaner_own_wait=13023595080).items():
    assert sum(c[field] for c in cases) == total
item, ref = sources()[0], load(IMPACT)[0]
first = rows[0]["groups"][0]


def reject(bad):
    try:
        verify(bad, item, ref)
    except ValueError:
        return
    raise AssertionError("incorrect event accepted")


reject(dict(rows[0], groups=rows[0]["groups"][:-1]))
reject(dict(rows[0], observer_sha256="wrong recording"))
for section, field, value in (("details", 0, "expiry"), ("details", 1, 0),
                              ("reads", 1, 4), ("reads", 2, 0), ("reads", 3, 10**12),
                              ("writes", 0, 4), ("writes", 3, 0), ("writes", 4, 10**12),
                              ("queues", 0, 21), ("queues", 2, 10**12)):
    bad = deepcopy(first)
    bad[section][0][field] = value
    reject(dict(rows[0], groups=[bad]+rows[0]["groups"][1:]))
bad = deepcopy(first)
bad["reads"].insert(0, bad["reads"][0])
reject(dict(rows[0], groups=[bad]+rows[0]["groups"][1:]))

sockets = list(map(json.loads, (folder/"docker-descriptor-reads.jsonl").read_text().splitlines()))
assert [s["case"] for s in sockets] == ["nested-"+v for v in
    ("native-off", "native-read", "seastar-read", "seastar-off", "four-off", "four-read")]
for s in sockets:
    n = 4 if "four" in s["case"] else 1
    active = s["case"].endswith("-read")
    assert len(s["owners"]) == n and s["checked"] == 2*n
    for o in s["owners"]:
        assert o["reads"] == 6*active and o["dense"] == active
        duration = o["duration_ns"]
        assert duration >= 100000000 and o["gap_ns"] <= duration <= (1+o["checks"])*o["gap_ns"]
        assert (2*o["silence_ns"] < duration) == active
        assert o["silence_ns"] <= duration <= (1+o["reads"])*o["silence_ns"]
    reads = n*(8 if active else 2)
    assert s["device"] == dict(num_read_ops=reads, bytes_read=12288*reads,
                               num_write_ops=2*n, bytes_written=16384*n)
