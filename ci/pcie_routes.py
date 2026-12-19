# SPDX-License-Identifier: BUSL-1.1
"""Infer the original virtual SSD connection owners and bound queueing by route."""
from collections import deque
import json

import pcie_staging as p
from cycle_ledger import layout, requests
from durable_report import check
from pcie_tail import bound
from pcie_wait import misses


def replay(row):
    info, plan = row["info"], row["plan"]
    owners = info["owners"]
    n, commands = 58000, 60*p.RATE
    check(row["route"] == "mtls" and info["rotate_accept"] == info["native_mtls"] == 1
          and info["shards"] == len(owners) == 4 and info["mtls_handshakes"] == info["mtls_authenticated"] == 21
          and info["mtls_pending"] == info["mtls_abandoned"] == info["mtls_limit_refused"] == 0
          and not row["ADMISSION"]["times"] and "preload_owners" not in plan and "key_lanes" not in plan
          and plan["keys"] == n and plan["clients"] == 20 and plan["seconds"] == 60 and plan["rate"] == p.RATE
          and plan["mixed_records"] == 1 and plan["churn_ms"] == 100
          and row["LOAD"]["completed"] == row["CAPACITY"]["offered"] == commands
          and not row["CAPACITY"]["refused"], "expected original serial client and isolated listener")
    accepted = [o["accepted"] for o in owners]
    check(sorted(accepted) == [5, 5, 5, 6], "unexpected rotation")
    preloader = accepted.index(6)
    placement = layout(n)
    preload = [placement.count(i) for i in range(4)]
    forwarded = [0 if i == preloader else v for i, v in enumerate(preload)]
    counts = [[0, 0] for _ in range(4)]
    direct = [0, 0]
    # One byte per request gives the destination. Origin depends only on lane.
    destinations = bytearray()
    for slot, (key, write) in enumerate(requests(n, commands)):
        owner = placement[key]
        destinations.append(owner)
        counts[owner][write] += 1
        if owner == (preloader + 1 + slot%20) % 4:
            direct[write] += 1
        else:
            forwarded[owner] += 1
    check(forwarded == [o["forwarded"] for o in owners] and sum(forwarded) == info["reactor_forwarded"],
          "cannot reproduce destination counters")
    check(all(preload[i] + counts[i][1] == o["async_commits"] + o["joined_sets"]
              for i, o in enumerate(owners)), "different SET distribution")
    totals = [sum(v) for v in zip(*counts)]
    check(totals == [row["GET"]["samples"], row["SET"]["samples"]] == [816000, 144000],
          "unexpected operation totals")
    return preloader, destinations, direct, [a-b for a, b in zip(totals, direct)]


def local(slot, preloader, destinations):
    return destinations[slot] == (preloader + 1 + slot%20) % 4


def assign(lanes, distance, capacity):
    """Match potential slow GETs to later GETs in the same lane, never to themselves."""
    unused = 0
    for sources, targets in lanes:
        pending = deque()
        i = 0
        for to in targets:
            while i < len(sources) and sources[i] < to:
                pending.append(sources[i])
                i += 1
            while pending and pending[0]+distance < to:
                unused += 1
                pending.popleft()
            for _ in range(min(capacity, len(pending))):
                pending.popleft()
        unused += len(pending) + len(sources)-i
    return unused


def guaranteed(lanes, distance, size):
    """Only matches from actual tail GETs count. Allow every unpaired candidate into the tail."""
    best = (0, 0, 0)
    for capacity in range(1, distance+1):
        if (size+capacity-1)//capacity <= best[0]:
            break
        unused = assign(lanes, distance, capacity)
        minimum = (size-unused+capacity-1)//capacity
        if minimum > best[0]:
            best = minimum, capacity, unused
    return best


def followers(row, start, destinations):
    floor, size, _, windows = bound(row)
    check(floor == 47_185_920 and size == 8160 and
          all(w["gets"] == 13600 for w in row["windows"]), "different GET ranks")
    bins = {w["second"]-1 for w in windows}
    # Each source can force waits for up to 37 following slots on that lane.
    # Keep targets across window boundaries. Process each target just once.
    stride = 20*p.NS
    included = sorted({i for s in bins for i in range(s*p.RATE, min((s+1)*p.RATE+20*(floor//stride),
                                                                    len(destinations)))})
    sources = [[] for _ in range(20)]
    targets = [[[] for _ in range(20)] for _ in range(2)]
    for i in included:
        if p.is_set(i):
            continue
        step, lane = divmod(i, 20)
        if i//p.RATE in bins:
            sources[lane].append(step)
        targets[not local(i, start, destinations)][lane].append(step)
    results = []
    for threshold in (250000, 10000000, 20000000, 30000000):
        distance = (floor-threshold)//stride
        bounds = [guaranteed(list(zip(sources, group)), distance, size) for group in targets]
        results.append((threshold, distance, *bounds))
    return results


def markers(row, data, start, destinations):
    times, sequences = p.validate(row, data)
    slots = sorted(s for seq in sequences for s in seq)
    edges = p.precedence(slots, sequences)
    ordered = {i: times.get(i, 0) for i in slots}
    p.propagate(ordered, edges)
    check(all(ordered[i] == t for i, t in times.items()), "append order conflicts with timestamps")
    results = []
    for mode, constraints in (("Expiry", ()), ("Append", edges)):
        for error in (None, 5):
            staged = p.earliest(slots, times, error, constraints)
            waits = p.waiting(staged)
            for direct in (True, False):
                delays = [v for i, v in waits.items() if local(i, start, destinations) == direct]
                results.append((mode, error, direct, sum(v >= 250000 for v in delays),
                                sum(v >= 47185920 for v in delays), max(delays, default=0), sum(delays)))
    return results, times


def tables(row, data):
    start, destinations, direct, forwarded = replay(row)
    rtt, _ = misses(row)
    yield "| Route | Timed GETs | Timed SETs | Minimum GET RTT misses |"
    yield "| --- | ---: | ---: | ---: |"
    for label, totals in (("Local", direct), ("Forwarded", forwarded)):
        yield (f"| {label} | {totals[0]:,} | {totals[1]:,} | "
               f"{max(0, totals[0] - (row['GET']['samples'] - rtt)):,} |")
    yield ""
    yield "| Prior wait ms | Slots ahead | Local GETs ≥ | Limit | Unpaired | Forwarded GETs ≥ | Limit | Unpaired |"
    yield "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for threshold, distance, first, second in followers(row, start, destinations):
        yield (f"| {threshold/1e6:g} | {distance} | {first[0]:,} | {first[1]} | {first[2]:,} | "
               f"{second[0]:,} | {second[1]} | {second[2]:,} |")
    yield ""
    groups, times = markers(row, data, start, destinations)
    yield "| Evidence | Rate allowance | GET route | ≥250 µs | ≥47.185920 ms | Longest ms | Cumulative s |"
    yield "| --- | --- | --- | ---: | ---: | ---: | ---: |"
    for mode, error, direct, late, tail, peak, total in groups:
        yield (f"| {mode} | {'Order only' if error is None else '5%'} | {'Local' if direct else 'Forwarded'} "
               f"| {late:,} | {tail} | {peak/1e6:.4f} | {total/1e9:.3f} |")

    yield ""
    yield "| SET route | PX markers | Markers delayed ≥47.185920 ms | Longest lower bound ms | Slots over the threshold |"
    yield "| --- | ---: | ---: | ---: | --- |"
    staged = p.earliest(times, times, 5)
    for direct in (True, False):
        group = {i: t-i*p.NS for i, t in staged.items() if local(i, start, destinations) == direct}
        slots = [str(i) for i in sorted(group) if group[i] >= 47_185_920]
        yield (f"| {'Local' if direct else 'Forwarded'} | {len(group)} | {len(slots)} | "
               f"{max(group.values())/1e6:.4f} | {', '.join(slots) or 'None'} |")


if __name__ == "__main__":
    row = json.loads(p.SOURCE.read_text())
    data = json.loads(p.SOURCE.with_name("gce-pcie-staging.json").read_text())
    print("\n".join(tables(row, data)))
