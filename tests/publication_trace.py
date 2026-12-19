# SPDX-License-Identifier: BUSL-1.1
"""Reject reordered callbacks and reconcile every retained trial against independent counters."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys
from types import SimpleNamespace

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import publication_report as p


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid publication accepted")


def command(op, start, duration=100):
    return ord(op), start, start+duration, 1, start+duration, duration


events = [command(k, 100+i*200) for i, k in enumerate("BBFDFFDF")]
series = [[0]*4+[4, 0, 0, 0, 4, 0, 0, 0]+[0]*5]
groups = {(410, 615, 815, 1030), (1010, 1215, 1415, 1615)}
observed = p.commands(events, 0, series, groups, 1700)
assert observed["commits"] == observed["foreground"] == 2 and not observed["partial"]
assert observed["B"] == observed["D"] == 2 and observed["F"] == 4
reject(p.commands, events[:3]+events[4:], 0, series, groups, 1700)
reject(p.commands, [*events[:-1], command("F", 1360)], 0, series, groups, 1700)
reject(p.commands, [*events[:-1], command("R", 1500)], 0, series, groups, 1700)
reject(p.commands, events, 0, [[0]*17], groups, 1700)
reject(p.commands, events, 0, series, groups | {(415, 615, 815, 1040)}, 1700)
reject(p.commands, events, 0, series, {(410, 605, 750, 1030)}, 1700)
partial = events+[command("B", 2000)]
larger = deepcopy(series)
larger[0][4] += 1
reject(p.commands, partial, 0, larger, groups, 2100)
assert p.commands(partial, 0, larger, groups, 1900)["partial"]

# Later GETs due 1.25 and 2.5 ms after slot zero. Clip one command
# across the admission edge and another at readiness, counting no future work.
cohort = SimpleNamespace(due=[[1250000, 2500000]], sums=[[0, 1250000, 3750000]])
requests = [(0, "SET", 1_000_000, 4_000_000, 1_000_000)]
events = [command("B", 500_000, 1_500_000), command("F", 2_500_000, 40_000),
          command("D", 3_000_000, 2_000_000)]
exact = p.charges(events, requests, cohort, 0)["SET"]
assert exact == dict(work=4_250_000, B=750_000, D=2_000_000, F=80_000, gap=2_750_000, frequent=80_000)
minimum = p.charges(events, requests, cohort, 5)["SET"]
assert all(0 <= v <= exact[k] for k, v in minimum.items())

path = repo/"docs/results/docker-publications.jsonl"
if path.exists():
    items = list(map(json.loads, path.read_text().splitlines()))
    assert [i["row"].get("rotation_trial") for i in items] == [None, 1, 2, 5, 6]
    repeat = json.loads((path.parent/"docker-publication-repeat.jsonl").read_text())
    assert repeat["row"]["rotation_trial"] == 1
    assert len({i["publications"]["sha256"] for i in [*items, repeat]}) == 6
    with redirect_stdout(StringIO()):
        p.report(items)
        p.report([repeat])
        reject(p.report, items+[items[-1]])
    bad = deepcopy(items[1])
    bad["publications"]["owners"][0]["whole"][0] += 1
    reject(p.verify, bad)
    bad = deepcopy(items[2])
    bad["publications"]["owners"][1]["prior"]["GET"]["gap"] = bad["tail"]["elapsed"]
    reject(p.verify, bad)
    bad = deepcopy(items[3])
    bad["publications"]["owners"][2]["F"] -= 1
    reject(p.verify, bad)
