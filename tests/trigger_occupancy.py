# SPDX-License-Identifier: BUSL-1.1
"""Check stage accounting against a tick-by-tick simulation and real restarts."""
from collections import Counter
from copy import deepcopy
import json
from pathlib import Path
import random
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from owner_lanes_report import FLOOR, replay
from inbox_report import analyze
from trigger_report import ARCHIVE, advance_table, crossing, integrate, rotation_table, series, validate
from trigger_trial import cases, thresholds


def direct(seed):
    # Tied endpoints, multiple queued exchanges, zero-length intervals
    # and send samples on either side of a permit release.
    rng = random.Random(seed)
    work = []
    for _ in range(16):
        a = rng.randrange(32)
        b = a+rng.randrange(12)
        c = b+rng.randrange(8)
        work.extend([(a, b, "window"), (b, c, "queue"), (c, c+rng.randrange(13), "data")])
    jobs = [(8, 20, "publish"), (20, 30, "expiry")]
    cost, queued = Counter(), Counter()
    total = full = over = 0
    for t in range(64):
        running = Counter(k for a, b, k in work if a <= t < b)
        waiting = running.pop("window", 0)
        total += waiting
        if sum(running.values()) > 4:
            over += waiting
        if sum(running.values()) == 4:
            full += waiting
            for k, n in running.items():
                cost[k] += waiting*n
            for a, b, k in jobs:
                if a <= t < b:
                    queued[k] += waiting*running["queue"]
    observed = integrate(work+jobs, 4)
    assert (total, full, over) == (observed["wait_ns"], observed["full_ns"], observed["over_ns"])
    assert +cost == observed["stages"] and +queued == observed["maintenance"]


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent trigger evidence")


for seed in range(50):
    direct(seed)
reject(integrate, [(2, 1, "queue")], 1)
reject(integrate, [(0, 1, "undefined")], 1)
trials = cases()
assert [c.name[3:] for c in trials] == [c.name[3:] for c in trials[::-1]]
assert Counter((c.trigger, c.recording) for c in trials) == {
    (k, r): 2 for k in ("none", "all", "0", "1", "2", "3") for r in ("slices", "plain")}
assert thresholds(trials[0], 92) == [92, 92, 92, 75]
reject(thresholds, trials[0], 75)
reject(thresholds, trials[0]._replace(trigger="4"), 92)
reject(thresholds, trials[0]._replace(no_clean=True), 92)

for advance, root in ((False, ARCHIVE/"rotation"), (True, ARCHIVE/"advance")):
    reports = series(root, advance)
    table = advance_table if advance else rotation_table
    assert "\n".join(table(reports)) in (ARCHIVE.parents[1]/"trigger.md").read_text()
    for case, r in zip(cases(advance), reports, strict=True):
        folder = root/case.name
        if (folder/"requests.bin.gz").exists():
            assert r["profile"] == replay(folder, occupancy=True)
    print(len(reports), "identical schedules and cold scans with owner trigger checks")

def before_cleaning(path, profile):
    """Replay the threshold crossing on the original common monotonic clock."""
    first = profile["first"]
    assert first["slot"] == 1301 and first["head"]["slot"] == 1181
    threshold = first["slot"]*125000 + FLOOR
    assert threshold < profile["maintenance"]["starts"][3] == 212186834
    socket = []
    stages = []

    def observe(slot, sock, owner, write, due, prior, eligible, sent, issued, finish, spans):
        if sock == first["socket"] and 1181 <= slot <= first["slot"]:
            socket.append((slot, owner, write, finish))
            if slot == first["slot"]:
                assert prior-due == first["waiting_ns"] == 27596542
                assert sent-eligible == 24733542 and prior <= eligible < threshold < sent
                stages.append((eligible, threshold, "window"))
        if owner == 3 and sent < threshold:
            stages.extend((a, b, k) for k, a, b in spans)

    analyze(path, observe)
    assert socket == [(1181, 3, True, 189700000), (1261, 2, False, 190221542), (1301, 3, False, 216387334)]
    assert integrate(stages, 16)["full_ns"] == 18304753


before_cleaning(root/reports[0]["name"], reports[0]["profile"])
evidence = crossing(root/reports[0]["name"])
assert evidence["slot"] == 1301 and evidence["owner"] == 3 and evidence["overlapping_groups"] == 4
assert evidence["partition_ns"] == {"set": 18873835, "get+set": 22207085, "get": 193625,
                                    "expiry": 355709, "expiry+get": 5469333, "other": 86333}
assert evidence["publication_ns"] == dict(prepare=16035166, data=12020334, flush=5987458,
                                          descriptor=2135708, final_flush=4902254)
assert evidence["union_ns"] == dict(clean=0, get=27870043, set=41080920, expiry=5825042)
reject(crossing, ARCHIVE/"rotation/05-NS")
trial = json.loads((root/reports[0]["name"]/"verified.json").read_bytes())
for field in ("stages", "maintenance", "full_ns", "wait_ns"):
    p = deepcopy(reports[0]["profile"])
    graph = p["occupancy"][0]
    if field == "maintenance":
        graph[field]["publish"] = 1
    elif field == "stages":
        graph[field]["queue"] = graph[field].get("queue", 0) + 1
    else:
        graph[field] += 1
    reject(validate, p, trial["recovered"], trial["thresholds"])
