# SPDX-License-Identifier: BUSL-1.1
"""Compare the ordered-append bounds with enumerated completed sets on small schedules."""
from copy import deepcopy
from itertools import product
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import write_onsets as w


def reject(row):
    try:
        w.verify(row, refs[0])
    except ValueError:
        return
    raise AssertionError("invalid onset accepted")


def brute(sequences, edges, pages, radius, first, last):
    # No propagated bounds or compact per-owner dependency vectors. Try
    # every set of completed requests and every instant within the bounds.
    slots = list(pages)
    outcomes = set()
    for mask in range(1 << len(slots)):
        done = {s for j, s in enumerate(slots) if mask & (1 << j)}
        if any(b in done and a not in done for a, b in edges):
            continue
        lo = max([0] + [first[s] for s in done])
        hi = min([16] + [last[s] for s in slots if s not in done])
        choices = []
        for seq in sequences:
            left = max([0]+[pages[s][1]+1 for s in seq if s in done])
            right = min([100]+[pages[s][0] for s in seq if s not in done])
            choices.append([p for p in range(0, pages[seq[-1]][1]+radius+5, 4)
                            if left <= p+radius and p-radius <= right])
        outcomes.update(product(range(lo, hi+1), product(*choices)))
    return outcomes


rng = random.Random(799)
for trial in range(300):
    n = rng.randrange(2, 5)
    order = list(range(rng.randrange(n, 9)))
    owner = list(range(n)) + [rng.randrange(n) for _ in order[n:]]
    rng.shuffle(owner)
    sequences = [[s for s in order if owner[s] == i] for i in range(n)]
    lanes = [rng.randrange(3) for _ in order]
    edges = [(i, j) for i in order for j in order[i+1:]
             if owner[i] == owner[j] or lanes[i] == lanes[j]]
    pages = {}
    for seq in sequences:
        start = 1
        for s in seq:
            finish = start + rng.randrange(3)
            pages[s] = start, finish
            start = finish + rng.randrange(1, 5)
    first = {s: 2*s-rng.randrange(5) for s in order}
    last = {s: 2*s+rng.randrange(5) for s in order}
    radius = rng.randrange(3)
    expected = brute(sequences, edges, pages, radius, first, last)
    w.incident.propagate(first, edges)
    for i, j in reversed(edges):
        last[i] = min(last[i], last[j])
    deps = w.prefixes(sequences, edges)
    options = [list(w.candidates(seq, pages, radius, deps, first, last, 0, 16, 4))
               for seq in sequences]
    actual = {(t, locations) for lo, hi, locations in w.simultaneous(options)
              for t in range(lo, hi+1)}
    assert actual == expected, trial

# A short nested interval cannot move the right edge backwards.
assert [len(g) for g in w.groups([[0, 50], [10, 11], [55, 60], [66, 70]], 5)] == [3, 1]
cmds = [[100, 1000, i % 4, i, 0] for i in range(16)]
assert list(w.bursts(cmds[:-1], [], 20)) == []
assert list(w.bursts(cmds, [[90, 100, 110]]*4, 20))[0][-1] == [2]*4
cmds = [x for x in cmds if x[2] != 3]*2
assert not list(w.bursts(cmds, [], 20))

refs = [json.loads(line) for line in w.SOURCE.read_text().splitlines()]
rows = [json.loads(line) for line in w.SOURCE.with_name("gce-write-onsets.jsonl").read_text().splitlines()]
w.probe.verify(refs)
for row, ref in zip(rows, refs, strict=True):
    w.verify(row, ref)
assert [sum(q) for q in zip(*(w.totals(r["bursts"]) for r in rows if r["trial"] in w.MIXED))] == [
    551, 531, 455, 7, 2]
for k in (3, 5, 12, 14):
    assert not rows[k-1]["bursts"]
for field in ("sha256", "bursts", "sensitivity"):
    bad = deepcopy(rows[0])
    bad[field] = rows[2][field]
    reject(bad)
for col, index in [(0, 0), (1, 1), (3, 2), (4, 0)]:
    bad = deepcopy(rows[0])
    bad["bursts"][0][col][index] = -1
    reject(bad)
begin, end, windows = w.placement()
assert (begin, end) == (57073010484, 58997312499)
assert windows[4] == windows[8] == [(58742500000, 58788250258, (16128, 7424, 18176, 36352))]
assert all(not (a <= 57_752_000_000 <= b) for matches in windows.values() for a, b, _ in matches)

def archived_oracle():
    # Separate check on the real capture. Walk every cut between adjacent
    # records. Use bitsets of completed SETs and direct lane dependencies,
    # without the transitive prefix algorithm or timestamp propagation.
    p = w.incident
    data = json.loads(p.SOURCE.with_name("gce-pcie-staging.json").read_text())
    row = json.loads(p.SOURCE.read_text())
    ids = {}
    owners = [[] for _ in range(4)]
    last = [0]*20
    for s, pos, deadline, _ in data["records"]:
        if p.BEGIN <= s < p.END:
            owner, offset = divmod(pos, p.SLICE)
            if offset < (data["heads"][owner][0]+2)*p.PAGE:
                offset += p.SLICE
            finish = offset+len(p.original(s, deadline))+4
            bit = 1 << len(ids)
            ids[s] = bit, last[s % 20]
            last[s % 20] = bit
            owners[owner].append((offset//p.PAGE, (finish-1)//p.PAGE+1, s))
    possible = [(0, 60*10**9, 0, 0)]
    for records in owners:
        records.sort()
        latest = 60*10**9
        ends = []
        for _, _, s in reversed(records):
            latest = min(latest, (s+20)*62500 + row["windows"][(s+20)//16000]["max_ns"])
            ends.append(latest)
        local = []
        lo = done = need = 0
        for (_, end, s), (start, _, _) in zip(records, records[1:]):
            bit, prior = ids[s]
            done |= bit
            need |= prior
            lo = max(lo, s*62500)
            ends.pop()
            if end <= start and any(min(page % 256, -page % 256) <= 4 for page in range(end, start+1)):
                local.append((lo, ends[-1], done, need))
        possible = [(max(a, c), min(b, d), done | have, need | deps)
                    for a, b, have, deps in possible for c, d, done, need in local
                    if max(a, c) <= min(b, d)]
    return [(lo, hi) for lo, hi, done, need in possible if done & need == need]


feasible = archived_oracle()
assert (min(a for a, b in feasible), max(b for a, b in feasible)) == windows[4][0][:2]
print("300 exhaustive comparisons, 16 probes and original four-owner placement bounds passed")
