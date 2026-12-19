# SPDX-License-Identifier: BUSL-1.1
"""Bound client and storage progress during the late SETs in the original SSD capture."""
import argparse
import json
from pathlib import Path

from durable_report import check
import pcie_staging as p


def stage_bounds(slots, times, edges, error, ceilings):
    """Bound each SET stage in client nanoseconds. Edges are in topological order."""
    check(error is None or 0 <= error < 100, "invalid clock rate allowance")
    check(set(times) <= set(slots), "unknown marker")
    low = p.earliest(slots, times, error, edges)
    high = {}
    for i in slots:
        # This SET must be staged before its own ACK and before the
        # next GET is verified, even if the two straddle a second.
        check(not p.is_set(i+20), "SET without following GET")
        high[i] = min(ceilings[i], ceilings.get(i+20, ceilings[i]))
    for i, j in reversed(edges):
        high[i] = min(high[i], high[j])
    # If stage j cannot be later than H and j - i >= D, i <= H - D.
    # This holds for negative D as well. Round all bounds outwards.
    prior = high.copy()
    for i, t in times.items():
        for j, r in times.items():
            if error is not None:
                high[i] = min(high[i], prior[j]-p.difference(r, t, error))
            elif t < r:
                high[i] = min(high[i], prior[j])
    for i, j in reversed(edges):
        high[i] = min(high[i], high[j])
    check(all(i*p.NS <= low[i] <= high[i] for i in slots), "empty SET interval")
    return low, high


def exchanges(begin, end, low, high, ceilings):
    """Return earliest possible send, earliest and latest reply for every command."""
    check(begin % 20 == end % 20 == 0 and begin < end, "unaligned schedule")
    result = {}
    for lane in range(20):
        prior = 0
        for i in range(begin+lane, end, 20):
            send = max(i*p.NS, prior)
            reply = max(send, low[i]) if p.is_set(i) else send
            result[i] = send, reply
            prior = reply
        following = ceilings[end-20+lane]
        for i in range(end-20+lane, begin-1, -20):
            finish = min(ceilings[i], following)
            send, reply = result[i]
            check(reply <= finish, "empty client reply interval")
            result[i] = send, reply, finish
            # This command can finish after its own stage. The previous
            # command must finish before this command can even be sent.
            following = min(finish, high[i]) if p.is_set(i) else finish
    return result


def last_before(target, times, edges):
    """Every reply strictly earlier on a listed lane precedes the target's stage."""
    earlier = {target}
    if target in times:
        earlier.update(i for i, t in times.items() if t < times[target])
    for i, j in reversed(edges):
        if j in earlier:
            earlier.add(i)
    last = [-1]*20
    for i in earlier:
        last[i%20] = max(last[i%20], i)
    return last


def gap_limit(start, end, intervals):
    """Upper bound on a continuous interval with no verified replies."""
    check(start <= end, "negative interval")
    # For a proposed pause starting at x, every reply with L > x must
    # occur at or after the pause ends. Its U bounds that end. Moving
    # x left until the next lower endpoint can only enlarge the bound.
    right, longest = end, 0
    for low, high in sorted(intervals, reverse=True):
        check(low <= high, "reversed reply interval")
        if start < low < end:
            longest = max(longest, right-low)
            right = min(right, high)
    return max(longest, right-start)


def during(target, low, high, events, times, edges):
    """Count guaranteed replies and whole requests between due time and staging."""
    start = target*p.NS
    last = last_before(target, times, edges)
    replies, whole = [], []
    for i, (send, reply, finish) in events.items():
        # A reply is required before a later SET on the same connection.
        # Otherwise demand a strict separation of the two timing bounds.
        if reply > start and (finish < low[target] or i < last[i%20]):
            replies.append(i)
            if send > start:
                whole.append(i)

    def gap(mod):
        # Even if the target staged early, a gap inside the real wait
        # cannot exceed the largest possible gap in this larger interval.
        return gap_limit(start, high[target], ((l, u) for i, (_, l, u) in events.items()
                                              if i % mod == target % mod))
    return replies, whole, gap(20), gap(2)


def ceilings_for(row, begin, end):
    return {i: i*p.NS + (row["SET"]["max_ns"] if p.is_set(i) else
            row["windows"][i//p.RATE]["max_ns"])
            for i in range(begin, min(end+20, row["LOAD"]["completed"]))}


def windows(row):
    floor, _, _, _ = p.bound(row)
    plan = row["plan"]
    check(floor == 47_185_920 and plan["seconds"] == 60 and plan["mixed_records"] == 1
          and row["info"]["shards"] == 4 and row["info"]["durability"] == "durable"
          and row["SET"]["samples"] == 144000 and row["GET"]["samples"] == 816000
          and row["LOAD"]["completed"] == 960000 and row["SET"]["max_ns"] > 0
          and all(w["gets"] == 13600 and w["sets"] == 2400 and not w["refused"]
                  for w in row["windows"]), "expected the complete original schedule")
    # Include the following second for the last SET on each lane.
    return floor, ceilings_for(row, p.BEGIN, p.END)


def check_client(row, lines):
    """Match the original arrival plan, ranks, ceilings and window counters."""
    expected = ("LOAD", "DISPATCH", "GET", "GET_SUM", "SET", "SET_SUM", "CAPACITY")
    actual = {"windows": []}
    for line in lines:
        label, *fields = line.split()
        if label.startswith("keys="):
            fields.insert(0, label)
            label = "plan"
        elif label not in expected and label != "WINDOW":
            continue
        values = {k: int(v) for k, v in (f.split("=") for f in fields)}
        check(len(fields) == len(values), "duplicate client field")
        if label == "WINDOW":
            actual["windows"].append(values)
        else:
            check(label not in actual, "duplicate client summary")
            actual[label] = values
    check(all(actual.get(name) == row[name] for name in (*expected, "plan", "windows")),
          "different client counters")


def analyze(row, data):
    times, sequences = p.validate(row, data)
    slots = sorted(s for seq in sequences for s in seq)
    floor, ceilings = windows(row)
    modes = (("Marker order", times, [], None), ("Expiry 5%", times, [], 5),
             ("Append only", {}, sequences, None), ("Both 5%", times, sequences, 5))
    # Fix the subjects before using any conclusions about append order.
    base = p.earliest(slots, times, 5)
    targets = sorted(i for i in times if base[i]-i*p.NS >= floor)
    check(len(targets) == 4, "different set of delayed writes")
    for mode, marks, owners, error in modes:
        edges = p.precedence(slots, owners)
        ordered = {i: marks.get(i, 0) for i in slots}
        p.propagate(ordered, edges)
        check(all(ordered[i] == t for i, t in marks.items()), "marker reversal")
        low, high = stage_bounds(slots, marks, edges, error, ceilings)
        events = exchanges(p.BEGIN, p.END, low, high, ceilings)
        for s in targets:
            replies, whole, lane, worker = during(s, low, high, events, marks, edges)
            writes = [i for i in whole if p.is_set(i)]
            yield dict(mode=mode, slot=s, minimum=low[s]-s*p.NS, maximum=high[s]-s*p.NS,
                       lane=sum(i%20 == s%20 for i in replies), worker=sum(i%2 == s%2 for i in replies),
                       replies=len(replies), whole=len(whole), writes=len(writes),
                       owners=[sum(p.record_owner(i) == o for i in writes) for o in range(4)],
                       lane_gap=lane, worker_gap=worker)


def report(rows):
    print("| Evidence | SET slot | Stage delay ms | Same connection | Same worker | All replies | "
          "Complete exchanges | Of which SETs by owner 0 / 1 / 2 / 3 |")
    print("|---|---:|---:|---:|---:|---:|---:|---|")
    for r in rows:
        by_owner = " / ".join(map(str, r["owners"]))
        print(f'| {r["mode"]} | {r["slot"]:,} | {r["minimum"]/1e6:.3f}–{r["maximum"]/1e6:.3f} | '
              f'{r["lane"]} | {r["worker"]} | {r["replies"]} | {r["whole"]} | {by_owner} |')
    print()
    print("| Evidence | SET slot | Gap on its connection ms | Gap on its worker ms |")
    print("|---|---:|---:|---:|")
    for r in rows:
        print(f'| {r["mode"]} | {r["slot"]:,} | {r["lane_gap"]/1e6:.3f} | {r["worker_gap"]/1e6:.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--capture", type=Path, help="verify the projection against the original region")
    cli.add_argument("--client", type=Path, help="check the original client output")
    args = cli.parse_args()
    source = json.loads(p.SOURCE.read_text())
    projection = json.loads(p.SOURCE.with_name("gce-pcie-staging.json").read_text())
    if args.client:
        check_client(source, args.client.read_text().splitlines())
    if args.capture:
        check(p.extract(args.capture, source) == projection, "different projection")
    report(list(analyze(source, projection)))
