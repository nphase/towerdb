# SPDX-License-Identifier: BUSL-1.1
"""Cross-check owner queue time, cleaning phases and ordered local trace histories."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from path_report import report, validate, publications, write_delays
from reclaim_report import owner_slices


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("incorrect trace accepted")


def slices(text):
    return list(owner_slices(text, 2, True))


# Records interleave across reactors. Epochs and timing order are local.
clock = " ".join(f"{i} 0" for i in range(1, 10))
a = f"RECLAIM 0 42 0 12 9 1 {clock}\n"
b = f"RECLAIM 1 11 0 12 6 1 {clock}\n"
trailer = "RECLAIM_END 2\n"
assert len(slices(a + b + trailer)) == 2
for bad in (a + a, a + b.replace("1 11", "2 11"), b + a.replace("42 0", "42 1"),
            a + b.replace("12 6", "3 6"), b + a.replace("9 0", "2 0")):
    reject(slices, bad + trailer)
reject(slices, a + trailer)
assert publications([(2, 8), (1, 8), (8, 12)]) == [(1, 8), (8, 12)]
reject(publications, [(2, 8), (7, 9)])

# Three GETs across one group and a second publication. A follower's issue
# time differs but it must see the same data and both flush completions.
leader = (10, 20, 30, 40, 50, 60)
follower = (15, 21, 30, 40, 50, 60)
next_group = (60, 70, 80, 90, 100, 110)
matrix = write_delays([next_group, leader, follower], [(5, 23), (38, 77), (12, 27)])
assert matrix["queued"] == dict(prepare=20, data=10, flush=0, descriptor=0, final=0)
assert matrix["preparing"] == dict(prepare=8, data=7, flush=0, descriptor=0, final=0)
assert matrix["publishing"] == dict(prepare=0, data=0, flush=2, descriptor=10, final=10)
reject(write_delays, [leader, (15, 21, 31, 40, 50, 60)], [])
reject(write_delays, [leader, (55, 70, 80, 90, 100, 110)], [])
reject(write_delays, [(20, 10, 30, 40, 50, 60)], [])
reject(write_delays, [leader], [(25, 24)])

for suite in ("path", "front", "resume", "pending", "pending-repeat",
              "spread", "spread-repeat", "hold", "admit", "issued", "admit-repeat",
              "margin", "margin-repeat"):
    rows = list(map(json.loads, (repo / f"docs/results/docker-{suite}.jsonl").read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(suite.split("-")[0], rows)
    original = ("path", "front", "resume", "pending", "pending-repeat")
    doc = "read-queue.md" if suite in original else "write-delays.md"
    assert table.getvalue().strip() in (repo / "docs" / doc).read_text()
    for trial in rows:
        bad = deepcopy(trial)
        bad["exit"] = -9 if trial["exit"] == 0 else 0
        reject(validate, bad)
        if suite not in original:
            bad = deepcopy(trial)
            bad["client_cpus"] = [2, 4]
            reject(validate, bad)
        if suite.startswith("margin"):
            bad = deepcopy(trial)
            bad["plan"]["spin_us"] = 75
            reject(validate, bad)
        if trial["info"].get("queued_commit_gets"):
            assert sum(o["ring_queued_commit_gets"] for o in trial["info"]["owners"]) > 0
            bad = deepcopy(trial)
            bad["info"]["owners"][1]["ring_queued_commit_gets"] = 192000
            reject(validate, bad)
        if suite == "issued" and trial["CAPACITY"]["refused"]:
            bad = deepcopy(trial)
            detail = next(o["failures"] for o in bad["trace"]["owners"] if o.get("failures"))
            assert len(detail) == 4 and all(f["extra"] == 16 and f["free"] == 15 and
                                            f["retired"] == f["written"] == 12 for f in detail)
            detail[0]["free"] = 20
            reject(validate, bad)
            detail.pop(0)
            reject(validate, bad)
        if suite in ("hold", "issued"):
            bad = deepcopy(trial)
            bad["trace"]["owners"][0]["write_delays"]["queued"]["data"] += 1
            reject(validate, bad)
        if trial["info"].get("commit_gets"):
            assert sum(o["ring_before_clean_gets"] for o in trial["info"]["owners"]) > 0
            bad = deepcopy(trial)
            bad["info"]["owners"][0]["ring_before_clean_gets"] = 192000
            reject(validate, bad)
        if trial["info"].get("resume_gets"):
            assert sum(o["ring_resumed_gets"] for o in trial["info"]["owners"]) > 0
            bad = deepcopy(trial)
            bad["info"]["owners"][0]["ring_resumed_gets"] = 192000
            reject(validate, bad)
        if "trace" not in trial:
            continue
        for keys in (("blocked",), ("counts", "late"), ("owners", 1, "moved"),
                     ("owners", 2, "groups"), ("owners", 3, "slices"), ("owners", 0, "remote"),
                     ("owners", 2, "write_ns"), ("owners", 0, "phases", "source"),
                     ("totals", "late", "queue"), ("totals", "unblocked", "blocked"),
                     ("lanes", 1, "later", "seq"), ("lanes", 0, "peak", "ns", "blocked"),
                     ("lanes", 2, "first", "queue_clean")):
            bad = deepcopy(trial)
            node = bad["trace"]
            for key in keys[:-1]:
                node = node[key]
            node[keys[-1]] = 10**16
            reject(validate, bad)
