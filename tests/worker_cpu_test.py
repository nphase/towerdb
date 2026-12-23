# SPDX-License-Identifier: BUSL-1.1
"""Recompute dispatch evidence and verify the sealed but unrecovered control."""
from hashlib import sha256
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from worker_cpu_report import Poller, Row, dispatch, fields, report, table, verify
from live_cut import prefixes


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent worker record")


gaps = Poller([(1000, 701000, 100000), (801000, 1101000, 350000)])
assert gaps.inside(0, 2002000) == (1000000, 600000)
assert gaps.inside(401000, 1001000) == (500000, 200000)
assert gaps.inside(701000, 801000) == (0, 0)
reject(Poller, [(1, 800000, 1), (700000, 1000000, 0)])
reject(Poller, [(1, 800000, -1)])
# An interval on worker zero is attached to a completion on another
# socket. Clip against preparation and never charge worker one.
rows = [Row(i, 1, 0, 0, 100000, 0, 590000, 590001, 900000+i, 2,
            0, 0, 0, 0, 0, 600000 if i == 2 else 0) for i in range(3)]
result = dispatch(rows, 20000, [-1, -1, 100000])
assert result == dict(gets=3, late=3, after=3, gap=2, wait=1470000, wall=980000,
                      off=780000, inactive=2)
reject(dispatch, rows, 20000, [0, 0])

base = root/"docs/results/reclaim-reads"
doc = (root/"docs/client-cpu.md").read_text()
arms = []
for name in ("live-pair", "live-pair-loopback", "live-pair-target"):
    pair = report(base/name, "GF")
    assert "\n".join(table(pair)) in doc
    arms.extend(pair)
assert all("off" not in t for t in arms)
assert [sum(t[k] for t in arms) for k in ("gets", "late", "after", "gap")] == [102600, 5972, 5626, 3900]

failed = base/"client-timeout"
first = verify(failed/"1-F/stream.txt", deadlines=True)
receipt = json.loads((failed/"1-F/verified.json").read_text())["recovered"]
assert receipt["checked"] == 16000 and first["commands"] == 48000
assert all(receipt[k] == v for k, v in first.items() if k != "checked")
second = failed/"2-G"
body, seal = (second/"stream.txt").read_bytes().rsplit(b"CUT_SHA256 ", 1)
assert sha256(body).hexdigest() == seal.decode().strip()
lines = body.decode().splitlines()
plan = fields(lines[0].split())
assert "capture_first" not in plan and plan["prepare_depth"] == 16
items = [fields(l.split()[1:]) for l in lines if l.startswith("INTERRUPTED ")]
cut = prefixes(plan, items, sum(l.startswith("WINDOW ") for l in lines))
assert (cut["replies"], cut["acknowledged_sets"], cut["unresolved_commands"]) == (31372, 2905, 19)
assert len(cut["pending"]) == 7 and cut["pending"][99999998508-plan["live_first"]] == 19189
assert not any((second/name).exists() for name in ("verified.json", "interrupted.json"))
