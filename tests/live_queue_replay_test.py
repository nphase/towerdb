# SPDX-License-Identifier: BUSL-1.1
"""Check queue replay against exact lane delays and all matched captures."""
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from live_pair import Row, Server, stages
from live_queue_replay import Gaps, remaining, replay, report, table


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted invalid queue timing")


def row(slot, sent, finish, admit, issued, ready, *, previous=0, probe=None, worker=(0, 0), owner=0):
    r = Row(slot, int(probe is None), previous, 0, sent, 0, sent, sent, finish, 2,
            0, 0, 0, 0, *worker)
    start, end = probe or (0, 0)
    s = Server(slot%20+1, slot//20, 2-r.get, owner, owner, admit, issued, end, end,
               end, end, ready, ready, start, end, 0, 0, 0, 0)
    stages(s)
    return r, s


# Two overlapping probes count once. The third is on a different owner.
# The GET's next request on the same connection is due at 1 ms.
rows = [row(0, 0, 1_500_000, 100_000, 900_000, 1_400_000),
        row(1, 50_000, 950_000, 120_000, 150_000, 920_000, probe=(200_000, 500_000)),
        row(2, 100_000, 1_100_000, 130_000, 160_000, 970_000, probe=(400_000, 600_000)),
        row(3, 150_000, 1_090_000, 180_000, 200_000, 980_000, probe=(600_000, 900_000), owner=1),
        row(20, 1_500_000, 1_600_000, 1_510_000, 1_520_000, 1_580_000, previous=1_500_000)]
sample = replay(rows, 20_000, Gaps([(1, 500_000)]))
assert (sample["gets"], sample["carry"], sample["touched"]) == (2, 0, 1)
result = sample["results"]
assert result["actual"] == dict(p99=1_500_000, late=2, long=0)
assert result["probe"] == result["target"] == dict(p99=1_080_000, late=1, long=0)
assert result["get_queue"]["p99"] == 660_000 and result["rtt"]["p99"] == 0

# The request holding up the next GET can itself be a SET. Removing GET
# waits alone cannot free that lane. The worker gap straddles first send.
blocking = [row(0, 400_000, 1_500_000, 410_000, 1_200_000, 1_490_000,
                probe=(1_210_000, 1_230_000), worker=(100_000, 600_000)), rows[-1]]
trial = replay(blocking, 20_000)
p = trial["results"]
assert p["actual"]["p99"] == 600_000 and p["get_queue"]["late"] == 1
assert p["queues"]["late"] == 0 and p["worker"]["p99"] == 100_000
assert "target" not in p
shifted = [(r, Server(*s[:5], *(x+10**17 if x else 0 for x in s[5:]))) for r, s in blocking]
assert replay(shifted, 20_000) == trial
clipped = replay(rows[-1:], 20_000)
assert clipped["carry"] == 1 and clipped["results"]["rtt"]["p99"] == 500_000
assert remaining(500, 100, 370, 1) == 498 and remaining(500, 149, 370, 370) == 149
reject(remaining, 10, 0, 10, 11)
reject(replay, [blocking[0], (rows[-1][0]._replace(previous=1_400_000), rows[-1][1])], 20_000)
reject(replay, [rows[0], shifted[-1]], 20_000)

base = root/"docs/results/reclaim-reads"
doc = (root/"docs/live-pair.md").read_text()
runs = []
for name in ("live-pair", "live-pair-loopback", "live-pair-target"):
    pair = report(base/name, "GF")
    assert "\n".join(table(pair)) in doc
    runs.extend(pair)
assert len(runs) == 6 and all(t["gets"] == 17100 and not t["carry"] for t in runs)
assert [t["touched"] for t in runs] == [20, 138, 65, 21, 444, 356]
assert sum(t["results"]["rtt"]["p99"] >= 250_000 for t in runs) == 5
assert [runs[-1]["results"][k]["long"] for k in
        ("actual", "probe", "queues", "worker", "target", "service")] == [4337, 4337, 3549, 3308, 360, 227]
