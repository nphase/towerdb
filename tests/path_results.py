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
from path_report import report, validate, publications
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

for suite in ("path", "front", "resume", "pending", "pending-repeat"):
    rows = list(map(json.loads, (repo / f"docs/results/docker-{suite}.jsonl").read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(suite.split("-")[0], rows)
    assert table.getvalue().strip() in (repo/"docs/read-queue.md").read_text()
    for trial in rows:
        bad = deepcopy(trial)
        bad["exit"] = -9 if trial["exit"] == 0 else 0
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
