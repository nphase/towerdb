# SPDX-License-Identifier: BUSL-1.1
"""Match slow NVMe writes to foreground descriptor stages and maintenance."""
from bisect import bisect_left
from statistics import median

from durable_report import check
from owner_watch import BUDGET, NS, LIMIT
from pcie_trace import REQUEST


def split(events, groups, maintenance, begin, series):
    """Classify callbacks in whole seconds by the owner's steady clock."""
    bins = [[0, 0, 0] for _ in series]
    by_type = {kind: [0]*3 for kind in "BD"}
    groups = sorted(groups)
    ready = [g[2] for g in groups]
    ends = [points[-1] for _, points in maintenance]
    seen = {}
    counts = dict(cleaning=0, expiry=0, intervals=[])
    for kind, a, b, _, _, gap in events:
        j = b//NS-begin
        if not 0 <= j < len(bins):
            continue
        for i, inc in enumerate((1, int(gap >= BUDGET), int(b-a >= LIMIT))):
            bins[j][i] += inc
            by_type[kind][i] += inc
        if kind == "B":
            continue
        # Keep anonymous owner-local ranges on a common server timebase.
        counts["intervals"].append([a-begin*NS, b-begin*NS])
        # The descriptor command starts before the reactor stamps the
        # preceding flush. Its callback precedes submission of the final flush.
        index = bisect_left(ready, b)
        if index < len(groups):
            first, last, _ = groups[index]
            if a <= first <= b <= last:
                check(index not in seen, "duplicate descriptor command")
                seen[index] = (b-first, gap, b-a)
                continue
        i = bisect_left(ends, b)
        check(i < len(maintenance), "unclassified descriptor")
        op, points = maintenance[i]
        check(op in ("C", "E") and points[0] <= a <= b <= points[-1], "unmatched descriptor")
        counts["cleaning" if op == "C" else "expiry"] += 1
    # Match each second, not only the total. The W timeline was recorded
    # independently of these page labels and per-command events.
    check(bins == [s[5:8] for s in series], "unbalanced NVMe writes")
    # Bound the denominator independently of the threshold. Only the
    # completion instants of writes lasting >=250 us are recorded. Each
    # published group and each committed maintenance slice contributes
    # exactly one descriptor. A group straddling a bin edge is uncertain.
    windows = [(first, last) for first, last, _ in groups]
    windows.extend((points[0], points[-1]) for op, points in maintenance if op != "X")
    lo, hi = begin*NS, (begin+len(bins))*NS
    counts.update(min_descriptors=sum(lo <= a and b < hi for a, b in windows),
                  max_descriptors=sum(a < hi and lo <= b for a, b in windows))
    counts.update(foreground=len(seen), data=by_type["B"], descriptor=by_type["D"])
    # Charge one interval per publication, even for an eight-SET group.
    slow = [i for i, (start, end, _) in enumerate(groups)
            if start >= begin*NS and end < (begin+len(bins))*NS and end-start >= 1_000_000]
    mapped = [i for i in slow if i in seen]
    counts.update(stages=len(slow), matched=len(mapped),
                  elapsed=sum(groups[i][1]-groups[i][0] for i in slow),
                  before_callback=sum(seen[i][0] for i in mapped),
                  tight=sum(seen[i][1] < 50000 for i in mapped),
                  covered=sum(10*seen[i][0] >= 9*(groups[i][1]-groups[i][0]) for i in mapped),
                  max_gap=max((seen[i][1] for i in mapped), default=0))
    return counts


def analyze(raw, storage, slices, writes):
    groups = [set() for _ in writes]
    first = 1 << 64
    for x in REQUEST.iter_unpack(raw):
        first = min(first, x[5])
        if x[2] == 2:
            groups[x[4]].add(x[9:12])
    begin = (first+NS-1)//NS
    return [split(events, group, maintenance, begin, series)
            for events, group, maintenance, series in zip(writes, groups, slices, storage["owners"], strict=True)]


def verify(item):
    series = item["trace"]["storage"]["owners"]
    for row, bins, commits in zip(item["commands"], series, item["queue"]["commits"], strict=True):
        check(all(len(row[k]) == 3 and row[k][0] >= max(row[k]) and min(row[k]) >= 0
                  for k in ("data", "descriptor")), "invalid write counters")
        check(all(sum(b[i+5] for b in bins) == row["data"][i]+row["descriptor"][i]
                  for i in range(3)), "write count mismatch")
        previous = None
        by_second = [0]*len(bins)
        for a, b in row["intervals"]:
            check(b-a >= BUDGET and 0 <= b < NS*len(bins) and
                  (previous is None or a >= previous), "invalid descriptor interval")
            by_second[b//NS] += 1
            previous = b
        check(len(row["intervals"]) == row["descriptor"][0] and
              sum(b-a >= LIMIT for a, b in row["intervals"]) == row["descriptor"][2] and
              all(n <= s[5] for n, s in zip(by_second, bins, strict=True)), "late descriptor counts")
        writes = sum(b[4] for b in bins)
        check(0 <= row["min_descriptors"] <= row["max_descriptors"] <= writes and
              row["descriptor"][0] <= row["max_descriptors"] and
              row["data"][0] <= writes-row["min_descriptors"], "invalid descriptor denominator")
        check(row["foreground"]+row["cleaning"]+row["expiry"] == row["descriptor"][0] and
              min(row["foreground"], row["cleaning"], row["expiry"]) >= 0, "descriptor count mismatch")
        check(0 <= min(row["tight"], row["covered"]) <= max(row["tight"], row["covered"]) <=
              row["matched"] <= min(row["stages"], row["foreground"]) <= commits and
              max(row["stages"], row["foreground"]) <= commits and
              0 <= row["before_callback"] <= row["elapsed"] and
              row["elapsed"] >= 1_000_000*row["stages"] and
              (row["max_gap"] < 50000) == (row["tight"] == row["matched"]),
              "invalid long descriptor stages")


def components(rows):
    """Connected components of overlapping, half-open descriptor intervals."""
    intervals = sorted((a, b, i) for i, row in enumerate(rows) for a, b in row["intervals"])
    groups = []
    end = None
    for a, b, owner in intervals:
        if end is None or a >= end:
            groups.append([])
            end = b
        groups[-1].append((a, b, owner))
        end = max(end, b)
    return groups


def concurrent(rows):
    groups = components(rows)
    starts, finishes = [], []
    for group in groups:
        if len(group) != 4 or len({o for _, _, o in group}) != 4:
            continue
        a, b, _ = zip(*group)
        if max(a) >= min(b):
            continue  # Overlap through a chain is insufficient.
        starts.append(max(a)-min(a))
        finishes.append(max(b)-min(b))
    return dict(groups=len(groups), single=sum(len(g) == 1 for g in groups), four=len(starts),
                aligned=sum(a >= BUDGET and b < 50000 for a, b in zip(starts, finishes, strict=True)),
                start_ns=median(starts) if starts else 0, end_ns=median(finishes) if finishes else 0)


def report(items):
    print()
    print("| Run | Late data | Late descriptors | Foreground | Cleaning | Expiry | "
          "Stages ≥1 ms | Matched | ≥90% to callback | Gaps <50 µs | Stage s | To callback s |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for item in items:
        rows = item["commands"]
        fields = [sum(r[k][0] for r in rows) for k in ("data", "descriptor")]
        fields.extend(sum(r[k] for r in rows) for k in ("foreground", "cleaning", "expiry",
                                                       "stages", "matched", "covered", "tight"))
        times = [sum(r[k] for r in rows)/1e9 for k in ("elapsed", "before_callback")]
        print(f'| {item["run"]} | ' + " | ".join(f"{n:,}" for n in fields) +
              f" | {times[0]:.3f} | {times[1]:.3f} |")
    print()
    print("| Run | Overlap groups | Single writes | All four | Median start spread µs | "
          "Median callback spread µs | Starts ≥250 µs apart, callbacks <50 µs apart |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for item in items:
        c = concurrent(item["commands"])
        print(f'| {item["run"]} | {c["groups"]:,} | {c["single"]} | {c["four"]:,} | '
              f'{c["start_ns"]/1000:,.1f} | {c["end_ns"]/1000:,.1f} | {c["aligned"]:,} |')
