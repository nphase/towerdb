# SPDX-License-Identifier: BUSL-1.1
"""Check the insert planner with an independent hash and reconcile the captured trials."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys

from reactor_group import key_hash

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
import mset_report as runs
import mset_repeat
import mset_restore
import resume_report


def rejects(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent results")


def count(*args):
    return json.loads(subprocess.check_output([sys.argv[1], *map(str, args)]))


def reference(first, n, owners, workers, step):
    # Feed one ID at a time to an independent worker/owner matrix.
    total = 0
    groups = [[0]*7 for _ in range(owners)]
    for start in range(first, first+n, step):
        waiting = [[0]*owners for _ in range(workers)]
        for i in range(start, min(start + step, first+n)):
            h = key_hash(i.to_bytes(8, "little"))
            total += h
            w = ((i-start)//16) % workers
            owner = (h >> 48) % owners
            waiting[w][owner] += 1
            if waiting[w][owner] == 7:
                groups[owner][-1] += 1
                waiting[w][owner] = 0
        for pending in waiting:
            for i, left in enumerate(pending):
                if left:
                    groups[i][left-1] += 1
    return groups, total & runs.MASK


for owners, workers, step in ((1, 1, 1), (2, 3, 129), (3, 64, 1701), (4, 8, 4096),
                              (63, 1, 1000), (64, 7, 65536)):
    first = runs.LIMIT - 4111 if owners % 2 else 0
    args = first, 4111, owners, workers, step
    expected = reference(*args)
    for threads in (1, 3):
        scan = count(*args, threads)
        assert (scan["groups"], scan["hash_sum"]) == expected
        assert scan["threads"] == min(threads, (4111+step-1)//step)
        assert scan["id_sum"] == sum(range(first, first+4111)) & runs.MASK

for i, bad in enumerate((runs.LIMIT, 0, 65, 0, 1048577, 129)):
    args = [0, 1, 1, 1, 1, 1]
    args[i] = bad
    assert subprocess.run([sys.argv[1], *map(str, args)], capture_output=True).returncode == 2

live = json.loads((runs.RESULTS/"insert-counts-live.json").read_text())
args = runs.LIMIT-runs.COUNT, runs.COUNT, 4, runs.WORKERS, runs.STEP
assert count(*args, 2) == live
assert reference(*args) == (live["groups"], live["hash_sum"])
for field, bad in (("owners", 64), ("count", 1), ("id_sum", 42), ("groups", [[0]*7]*4)):
    rejects(runs.tally, {**live, field: bad}, 4, runs.COUNT)

rows = runs.read("docker-mset-runs.jsonl")
for field in ("controller_bytes", "controller_writes", "mset_commands", "mset_commits", "mset_extents"):
    for stage in ("load", "verify"):
        wrong = deepcopy(rows)
        wrong[1][stage][field][0] += 1
        rejects(runs.validate, wrong, live)
rejects(runs.validate, rows[::-2], live)
cuts = runs.read("docker-mset-cuts.jsonl")
rejects(runs.validate_cuts, cuts[:-1])
cuts[2]["published"] = True
rejects(runs.validate_cuts, cuts)

resume, = runs.read("docker-mset-resume.jsonl")
mixed, = runs.read("docker-mset-churn.json")
load = mixed["load"]
observed = mixed["mset_load"]
scan = count(load["first"], load["count"], 4, load["workers"], load["checkpoint_keys"], 2)
groups = scan["groups"]
commits = [sum(g) for g in groups]
data = [sum(g) + sum(g[4:]) for g in groups]
assert commits == load["msetnx_by_owner"]
assert observed == dict(combine=True, mset_extents=load["routing"]["observed_keys"], mset_commands=data,
                        mset_commits=commits, controller_writes=[1+c+d for c, d in zip(commits, data)])

for index, field in ((0, "controller_bytes"), (1, "controller_writes"), (2, "mset_extents")):
    wrong = deepcopy(resume)
    wrong["stages"][index][field][1] += 1
    rejects(resume_report.validate, wrong)
wrong = deepcopy(resume)
wrong["stages"][1]["report"]["reused"] += 1
rejects(resume_report.validate, wrong)

restored, stream = mset_restore.load(runs.RESULTS/"mset-restore")
assert restored[0]["mset_load"] == observed
assert restored[0]["recovered"]["turnover"]["in_window"]
for field in ("installed", "members", "files"):
    wrong = deepcopy(restored)
    target = wrong[-1]["replacement"]
    if field == "members":
        target[field][0] = wrong[1]["replacement"][field][0]
    elif field == "files":
        target[field][0]["sha256"] = "a" * 64
    else:
        target[field][0] -= 4096
    rejects(mset_restore.validate, wrong, stream)
wrong = deepcopy(restored)
wrong[1]["recovery_bytes"][2] += 4096
rejects(mset_restore.validate, wrong, stream)

doc = (root/"docs/mset-runs.md").read_text()
repeat = runs.RESULTS/"mset-repeat"
rows, timeline = mset_restore.load(repeat/"replacements")
wrong = deepcopy(rows[0])
wrong["recovered"]["owner_counts"]["sets_in_window"][1] += 1
rejects(mset_repeat.timed, wrong, timeline, repeat/"replacements/stream.txt")
for fn, args in ((runs.report, ()), (resume_report.report, (resume,)),
                 (mset_repeat.report, (repeat,)),
                 (mset_restore.report, (restored, stream))):
    out = StringIO()
    with redirect_stdout(out):
        fn(*args)
    for section in out.getvalue().strip().split("\n\n"):
        assert section in doc, section
