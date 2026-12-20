# SPDX-License-Identifier: BUSL-1.1
"""Compare recent publication activity at ordinary and leading cleaner starts."""
import argparse
from bisect import bisect_left
from hashlib import sha256
import json
from pathlib import Path

from descriptor_progress import groups, sources
from durable_report import check
from owner_watch import NS, snapshot
from pcie_trace import REQUEST


def counts():
    return dict(total=0, previous_set=0, under_50us=0, under_250us=0, recent_slow=0,
                completed=[0]*10)


def observe(counters, age, prior, since_slow, load):
    counters["total"] += 1
    counters["previous_set"] += prior == "S"
    counters["under_50us"] += age < 50000
    counters["under_250us"] += age < 250000
    counters["recent_slow"] += since_slow < 1000000
    counters["completed"][min(load, 9)] += 1


def collect(path, item):
    raw = (path/"requests.bin").read_bytes()
    check(len(raw) == 960000*REQUEST.size and sha256(raw).hexdigest() == item["trace"]["trace_sha256"],
          "wrong request recording")
    first, last = 1 << 64, 0
    sets = [dict() for _ in range(4)]
    for x in REQUEST.iter_unpack(raw):
        first, last = min(first, x[5]), max(last, x[12])
        if x[2] == 2:
            # One marker per committed group, irrespective of how many SETs joined.
            owner = sets[x[4]]
            owner[x[11]] = min(owner.get(x[11], x[7]), x[7])
    origin = (first+NS-1)//NS*NS
    limit = origin + item["trace"]["storage"]["seconds"]*NS
    selected = {g[0] for g in groups(item)}
    jobs, writes = [], []
    with (path/"observers.bin").open("rb") as f:
        check(sha256(f.read()).hexdigest() == item["observer_sha256"], "wrong observers")
        snapshot(f.fileno(), 4, first, last-first, timing=True, slices=jobs, writes=writes)
    schedules = []
    for foreground, work in zip(sets, jobs, strict=True):
        events = sorted([(a, b, "S") for b, a in foreground.items()] +
                        [(p[0], p[-1], k) for k, p in work if k != "X" and first <= p[0] <= p[-1] <= last])
        check(all(a < b and (not j or events[j-1][1] <= a)
                  for j, (a, b, _) in enumerate(events)), "overlapping owner publications")
        schedules.append(events)
    ends = sorted(b for schedule in schedules for _, b, _ in schedule)
    total, lead = counts(), counts()
    matched = set()
    for owner, schedule in enumerate(schedules):
        local = [b for _, b, _ in schedule]
        slow = {}
        for op, a, b, *_ in writes[owner]:
            if op != "D" or not first <= a <= b <= last:
                continue
            j = bisect_left(local, b)
            if j == len(local) or schedule[j][0] > a:
                check(not origin <= b < limit, "unmatched descriptor")
                continue
            check(j not in slow, "duplicate descriptor in a publication")
            slow[j] = (a-origin, b-origin, owner)
        prior_slow = first
        for j, (a, b, kind) in enumerate(schedule):
            leader = slow.get(j) in selected
            if leader:
                matched.add(slow[j])
            if kind == "C" and origin <= a < limit:
                check(j > 0 and a-first >= 1000000, "missing prehistory")
                load = bisect_left(ends, a)-bisect_left(ends, a-1000000)
                for target in ((total, lead) if leader else (total,)):
                    observe(target, a-local[j-1], schedule[j-1][2], a-prior_slow, load)
            if j in slow:
                prior_slow = b
    check(matched == selected, "unmatched leading descriptor")
    return dict(trace=item["trace"]["trace_sha256"], observers=item["observer_sha256"],
                cleaning=total, leading=lead)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path, help="directory with trace folders 5 to 14")
    root = cli.parse_args().folder
    for run, item in enumerate(sources(), 5):
        print(json.dumps(collect(root/str(run), item)))
