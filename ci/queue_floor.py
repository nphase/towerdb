# SPDX-License-Identifier: BUSL-1.1
"""Account for prior replies on GETs crossing the original p99 bin floor."""
from bisect import bisect_right
from hashlib import sha256
from itertools import accumulate

from blocked_queue import clipped
from durable_report import check
from owner_watch import recording_size, snapshot
from pcie_queue import uncovered, union
from pcie_trace import REQUEST, STAGES, durations, later_wait
from queue_origins import is_write
import request_gaps
import request_tcp
from request_delivery import RATE_ERROR
from slow_chain import FLOOR, PERIOD

EXTRA = ("before", "after", "unknown")
QUEUE = ("foreground", "cleaning", "expiry")
DIAGNOSTICS = ("gap", "changed", "millisecond", "five_ms", "at_floor", "largest")


def arrivals(ends):
    reads = [[] for _ in range(20)]
    result = dict(elapsed=0, prior=0, rtt=0, dispatch=0)
    for j, end in enumerate(ends):
        due = j*PERIOD
        if is_write(j) or end-due < FLOOR:
            continue
        reads[j%20].append(due)
        result["elapsed"] += end-due
        result["prior"] += max(0, ends[j-20]-due) if j >= 20 else 0
    return result, [(lane, list(accumulate(lane, initial=0))) for lane in reads]


def coverage(raw, slices):
    active = [[] for _ in range(4)]
    for x in REQUEST.iter_unpack(raw):
        active[x[4]].append((x[6], x[11]))
    for foreground, events in zip(active, slices, strict=True):
        merged = union(foreground)
        maintenance = uncovered(events, merged)
        yield merged, [b for _, b in merged], maintenance, [b for _, b, _ in maintenance]


def charge(q, clock, start, end, cost, intervals, stages, queue):
    """Use the earliest feasible start and shortest length for each interval."""
    admitted, ready = q[5], q[11]
    first, last = clock.earliest(admitted), clock.latest(ready)
    check(start <= first <= last <= end, "infeasible service interval")

    def minimum(ns):
        return ns*(100-RATE_ERROR)//100

    def stage(a, b):
        t = first + minimum(a-admitted)
        return cost(t, t+minimum(b-a))

    added = cost(start, first) + cost(last, end)
    stages["before"] += cost(start, first)
    stages["after"] += cost(last, end)
    at = admitted
    for name, ns in zip(STAGES[:10], durations(q)[:10], strict=True):
        amount = stage(at, at+ns)
        stages[name] += amount
        added += amount
        at += ns
    check(at == ready and added <= cost(start, end), "service time charged twice")
    stages["unknown"] += cost(start, end)-added
    # Foreground activity takes precedence over simultaneous maintenance.
    # These amounts are a subset of queue time. They are never added again.
    active, stops, maintenance, finishes = intervals
    a, b = q[16] or admitted, q[6]
    for left, right, _ in clipped(active, stops, a, b):
        queue["foreground"] += stage(left, right)
    for left, right, (kind,) in clipped(maintenance, finishes, a, b):
        queue["cleaning" if kind < 4 else "expiry"] += stage(left, right)


COMMANDS = ("all", "tight", "long", "long_tight")


def observe(path, begin, stop):
    """Match the 5 ms callbacks to the independently tagged write rows."""
    slices, writes = [], []
    result = dict(data=0, descriptor=0, owners=[], intervals=[], longest_ns=0)
    with (path/"observers.bin").open("rb") as source:
        data = source.read()
        check(len(data) == recording_size(4, True), "wrong owner recording size")
        result["observer_sha256"] = sha256(data).hexdigest()
        records = snapshot(source.fileno(), 4, begin, stop-begin, timing=True, slices=slices, writes=writes)
    windows = []
    for record, events in zip(records, writes, strict=True):
        spans = {k: [] for k in COMMANDS}
        slow, intervals = [], []
        for kind, a, b, checks, gap_end, gap in events:
            if b <= begin or a >= stop:
                continue
            result["longest_ns"] = max(result["longest_ns"], b-a)
            result["data" if kind == "B" else "descriptor"] += 1
            spans["all"].append((a, b))
            if gap < request_gaps.TIGHT:
                spans["tight"].append((a, b))
            if b-a >= 5_000_000:
                slow.append(["W", a-begin, b-begin, checks, gap_end-begin, gap])
                intervals.append([kind, a-begin, b-begin, gap])
                spans["long"].append((a, b))
                if gap < request_gaps.TIGHT:
                    spans["long_tight"].append((a, b))
        check(slow == [e for e in record["io"] if e[0] == "W"], "different slow-write callbacks")
        result["intervals"].append(intervals)
        result["owners"].append({k: len(v) for k, v in spans.items()})
        merged = {k: union(v) for k, v in spans.items()}
        windows.append({k: (v, [end for _, end in v]) for k, v in merged.items()})
    return result, slices, windows


def pending(q, clock, cost, windows):
    """Lower bound while this owner has both the request and a slow write outstanding."""
    start = q[16] or q[5]
    amount = 0
    for a, b, _ in clipped(*windows, start, q[11]):
        first = clock.earliest(a)
        amount += cost(first, first + (b-a)*(100-RATE_ERROR)//100)
    return amount


def concurrency(intervals, *, tight=False):
    """Count distinct owners with a slow write outstanding on one server clock."""
    points = []
    for owner in intervals:
        for a, b in union((a, b) for _, a, b, gap in owner if not tight or gap < request_gaps.TIGHT):
            points.extend(((a, 1), (b, -1)))
    totals = [0]*5
    if points:
        points.sort()
        last, active = points[0][0], 0
        for at, delta in points:
            totals[active] += at-last
            active += delta
            last = at
        check(not active, "missing write completion")
    return totals


def verify_io(io):
    digest = io["observer_sha256"]
    check(len(digest) == 64 and bytes.fromhex(digest).hex() == digest and len(io["owners"]) == 4 and
          min(io["data"], io["descriptor"], io["longest_ns"]) >= 0 and
          sum(x["all"] for x in io["owners"]) == io["data"]+io["descriptor"] and
          bool(sum(x["long"] for x in io["owners"])) == (io["longest_ns"] >= 5_000_000),
          "unbalanced callback counts")
    intervals = io.get("intervals", [])
    check(len(intervals) == 4, "missing owner timestamps")
    for counts, events in zip(io["owners"], intervals, strict=True):
        check(len(events) == counts["long"] and
              sum(x[3] < request_gaps.TIGHT for x in events) == counts["long_tight"] and
              all(k in ("B", "D") and 5_000_000 <= b-a <= io["longest_ns"] and 0 < gap <= b-a
                  for k, a, b, gap in events), "bad slow callback")
        check(set(counts) == set(COMMANDS) and
              0 <= counts["long_tight"] <= min(counts["long"], counts["tight"]) and
              counts["tight"]+counts["long"]-counts["long_tight"] <= counts["all"], "bad subsets")


    durations_ns = [b-a for events in intervals for _, a, b, _ in events]
    if durations_ns:
        check(max(durations_ns) == io["longest_ns"] and
              sum(i*n for i, n in enumerate(concurrency(intervals))) <= sum(durations_ns),
              "unbalanced slow writes")


def analyze(path, samples, clock, tcp, peer, gaps, trace, slices, windows):
    import reply_tcp
    starts, ends = samples[:2]
    result, lanes = arrivals(ends)
    raw = (path/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == trace["trace_sha256"], "different storage trace")
    owners = list(coverage(raw, slices))
    for op in ("GET", "SET"):
        result[op] = dict(count=0, wait=0, dispatch=0, stages=dict.fromkeys(STAGES[:10]+EXTRA, 0),
                          queue=dict.fromkeys(QUEUE, 0), writes=dict.fromkeys(COMMANDS, 0),
                          diagnostic=dict.fromkeys(DIAGNOSTICS, 0))
    for q in REQUEST.iter_unpack(raw):
        j = q[0]-1+20*q[1]
        times, prefix = lanes[j%20]
        due, start, end = j*PERIOD, starts[j], ends[j]
        available = max(due, ends[j-20]) if j >= 20 else due
        if not is_write(j) and end-due >= FLOOR:
            result["rtt"] += end-start
            result["dispatch"] += start-available
        i = bisect_right(times, due)
        if i == len(times) or times[i] >= end:
            continue

        def cost(a, b):
            return later_wait(times, prefix, due, a, b)

        op = result["SET" if is_write(j) else "GET"]
        wait = cost(start, end)
        op["count"] += 1
        op["wait"] += wait
        op["dispatch"] += cost(available, start)
        charge(q, clock, start, end, cost, owners[q[4]], op["stages"], op["queue"])
        for key, intervals in windows[q[4]].items():
            op["writes"][key] += pending(q, clock, cost, intervals)
        d = op["diagnostic"]
        gap, when = request_gaps.ROW.unpack_from(gaps, j*request_gaps.ROW.size)
        d["gap"] += cost(when-gap, when)
        before, after = request_tcp.ROW.unpack_from(peer, j*request_tcp.ROW.size)[-2:]
        tx = reply_tcp.ROW.unpack_from(tcp, j*reply_tcp.ROW.size)[-1]
        rx = reply_tcp.ROW.unpack_from(tcp, (j+20)*reply_tcp.ROW.size)[-2]
        if after > before or rx > tx:
            d["changed"] += wait
        for threshold, key in ((1_000_000, "millisecond"), (5_000_000, "five_ms"), (FLOOR, "at_floor")):
            if end-start >= threshold:
                d[key] += wait
        if wait > d["largest"]:
            d["largest"] = wait
            op["peak"] = dict(slot=j+1, lane=j%20+1, origin=q[3], owner=q[4],
                              start_ns=start, end_ns=end, prior_ns=available-due,
                              gap_ns=gap, client_delta=after-before, server_delta=rx-tx,
                              before_min_ns=clock.earliest(q[5])-start, after_min_ns=end-clock.latest(q[11]),
                              stages_ns=dict(zip(STAGES, durations(q), strict=True)),
                              followers=bisect_right(times, end-1)-i)
    return result


def verify(trace, result):
    tail = trace["tail"]
    expected = tail["scheduled"]
    check(expected > 0 and
          expected*FLOOR <= result["elapsed"] <= trace["slowest_get"]["elapsed_ns"]*expected and
          tail["rtt"]*FLOOR <= result["rtt"] and tail["prior"]*FLOOR <= result["prior"] and
          min(result["rtt"], result["dispatch"]) >= 0 and
          result["prior"]+result["rtt"]+result["dispatch"] == result["elapsed"],
          "wrong tail balance")
    prior = 0
    for name in ("GET", "SET"):
        op = result[name]
        d, stages, queue = op["diagnostic"], op["stages"], op["queue"]
        wait = op["wait"]
        check(set(stages) == set(STAGES[:10]+EXTRA) and set(d) == set(DIAGNOSTICS) and set(queue) == set(QUEUE)
              and min(*stages.values(), *queue.values(), *d.values(), op["dispatch"]) >= 0 and
              0 <= op["count"] <= trace[name]["total"] and bool(wait) == bool(op["count"]) and
              sum(stages.values()) == wait and sum(queue.values()) <= stages["queue"] and
              d["at_floor"] <= d["five_ms"] <= d["millisecond"] <= wait and max(d.values()) <= wait and
              (not d["changed"] or trace["client_during"]+trace["through_next_read"] > 0), "wrong prior stages")
        # The separate lower bounds need not be nested after rounding.
        costs = op["writes"]
        check(set(costs) == set(COMMANDS) and all(0 <= costs[k] <= wait and
              (not costs[k] or any(o[k] for o in trace["io"]["owners"])) for k in COMMANDS),
              "invalid callback overlap")
        check(("peak" in op) == bool(wait), "missing peak exchange")
        if wait:
            x = op["peak"]
            j = x["slot"]-1
            rtt = x["end_ns"] - x["start_ns"]
            stages_ns = x["stages_ns"]
            check(0 <= j < trace["requests"]-20 and x["lane"] == j%20+1 and
                  is_write(j) == (name == "SET") and 0 <= x["owner"] < 4 and 0 <= x["origin"] < 4 and
                  0 <= x["prior_ns"] <= x["start_ns"]-j*PERIOD and 0 < x["gap_ns"] <= rtt and
                  0 <= x["client_delta"] <= trace["client_during"] and
                  0 <= x["server_delta"] <= trace["through_next_read"] and
                  0 < x["followers"] <= expected and 0 < d["largest"] <= x["followers"]*rtt and
                  set(stages_ns) == set(STAGES) and min(*stages_ns.values(), x["before_min_ns"],
                                                       x["after_min_ns"]) >= 0 and
                  x["before_min_ns"] + x["after_min_ns"] +
                  sum(stages_ns[k] for k in STAGES[:10])*(100-RATE_ERROR)//100 <= rtt, "invalid peak")
        prior += wait + op["dispatch"]
    check(prior == result["prior"], "unaccounted waiting GETs")
