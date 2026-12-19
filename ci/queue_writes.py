# SPDX-License-Identifier: BUSL-1.1
"""Match queue starters to the same owner's recorded slow descriptor callbacks."""
from bisect import bisect_left, bisect_right
from hashlib import sha256

from durable_report import check
from owner_watch import snapshot

KINDS = ("own", "previous", "cleaning", "expiry")


def callbacks(folder, item, first, last, groups):
    """Match the exact commit or maintenance slice containing each write."""
    events, slices = [], []
    with (folder/"observers.bin").open("rb") as f:
        check(sha256(f.read()).hexdigest() == item["observer_sha256"], "wrong observers")
        snapshot(f.fileno(), 4, first, last-first, timing=True, slices=slices, writes=events)
    result = []
    for writes, jobs, commits in zip(events, slices, groups, strict=True):
        ordered = sorted(commits)
        ends = [ready for _, _, ready in ordered]
        stops = [points[-1] for kind, points in jobs]
        selected = []
        for label, a, b, _, _, gap in writes:
            if label != "D" or b <= first or a >= last:
                continue
            index = bisect_left(ends, b)
            if index < len(ends) and a <= ordered[index][0] <= b <= ordered[index][1]:
                kind, group = "previous", ends[index]
            else:
                i = bisect_left(stops, b)
                check(i < len(jobs) and jobs[i][0] in ("C", "E") and jobs[i][1][0] <= a,
                      "unmatched descriptor callback")
                kind, group = ("cleaning" if jobs[i][0] == "C" else "expiry"), None
            selected.append((a, b, gap, kind, group))
        result.append((selected, [x[1] for x in selected]))
    return result


def overlap(record, commands, elapsed):
    # Include the current SET group and any earlier write during the
    # wait to issue. Commands from other storage owners never count.
    entries, ends = commands
    enter, issue, ready = record[16] or record[5], record[6], record[11]
    i = bisect_right(ends, enter)
    covered, tight = dict.fromkeys(KINDS, 0), 0
    while i < len(entries) and entries[i][0] < ready:
        a, b, gap, kind, group = entries[i]
        if group == ready and record[2] == 2:
            check(a <= record[9] <= b <= record[10], "wrong descriptor group")
            ns, kind = b-max(a, issue), "own"
        else:
            ns = max(0, min(b, issue)-max(a, enter))
        covered[kind] += ns
        if gap < 50000:
            tight += ns
        i += 1
    total = sum(covered.values())
    check(0 <= tight <= total <= ready-enter, "overlapping callbacks")
    # Client elapsed time can include dispatch. Allow the server clock
    # interval to shrink by 5% when compared with the client interval.
    def majority(x):
        return 2*95*x > 100*elapsed
    label = "combined" if majority(total) else "other"
    for kind, length in covered.items():
        if majority(length):
            label = kind
    return label, majority(tight)
