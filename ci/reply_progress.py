# SPDX-License-Identifier: BUSL-1.1
"""Conservative client progress bounds on a two-worker serial schedule."""
from durable_report import check
from isolated_arrivals import upper

LONG = 1_000_000


def sweeps(lane,start,end,neighbors):
    """Bound visits with other TLS operations, even when no polls were logged.

    Rotate the order to start just after this connection. Any non-increasing
    step between two observed positions needs a visit to this pending lane.
    Tied timestamps are collapsed so no ordering is inferred inside a tie.
    """
    check(1 <= lane <= 20 and start < end,"bad busy interval")
    events = {}
    prior = {}
    count = same = 0
    for slot,a,b in neighbors:
        other = slot%20+1
        check(other != lane and slot >= 0 and
              start < a <= b < end and prior.get(other,-1) <= a,"unordered peer exchange")
        count += 1
        prior[other] = b
        if (other-lane)%2:
            continue
        same += 1
        for t in (a,b):
            events.setdefault(t,(other-lane)%20)
    ordered = sorted(events.items())
    intervals = [(a,b) for (a,x),(b,y) in zip(ordered,ordered[1:]) if x >= y]
    # A forced opportunity can land anywhere in its interval. Maximize
    # distance from the previous left edge to the next right edge.
    left = start
    largest = 0
    for a,b in intervals:
        largest = max(largest,b-left)
        left = a
    return dict(peers=count,same=same,visits=len(intervals),blind_ns=max(largest,end-left))


def lower(admit,other,dispatch):
    delta = admit-other
    return dispatch+delta-(5*abs(delta)+99)//100


def longest(arrivals):
    return max((a["peak"] for a in arrivals if a["peak"]),
               key=lambda x:x["prior_ns"],default=None)


def progress(columns,clocks,arrivals):
    starts,ends,admits,ready,sends = columns
    slow = []
    for j,(a,b) in enumerate(zip(starts,ends,strict=True)):
        if b-a < LONG:
            continue
        latest = clocks.latest(sends[j])
        if b-latest >= LONG:
            slow.append((b-latest,j))
    # Keep only the largest examples. Bound memory and output even if
    # thousands of requests are late. Fewer peers still give a valid bound.
    samples = []
    for delay,j in sorted(slow,reverse=True)[:4]:
        end = ends[j]
        begin = end-delay
        for k,(t,done) in enumerate(zip(ready,ends,strict=True)):
            if upper(sends[j],t,done) == begin:
                witness = [k,t,done]
                break
        else:
            raise ValueError("missing clock witness")
        neighbors = []
        for k,(a,b) in enumerate(zip(starts,ends,strict=True)):
            if k%20 != j%20 and begin < a <= b < end:
                neighbors.append([k,a,b])
                if len(neighbors) == 256:
                    break
        samples.append(dict(slot=j,start=starts[j],finish=end,admit=admits[j],
                            ready=ready[j],sent=sends[j],after_ns=delay,witness=witness,
                            neighbors=neighbors,**sweeps(j%20+1,begin,end,neighbors)))
    result = dict(count=len(slow),samples=samples)
    peak = longest(arrivals)
    if peak:
        j = peak["first"][0]
        earliest = clocks.earliest(admits[j])
        for k,(other,dispatch) in enumerate(zip(admits,starts,strict=True)):
            if lower(admits[j],other,dispatch) == earliest:
                result["origin"] = dict(slot=j,before_ns=earliest-starts[j],
                                        witness=[k,other,dispatch])
                break
        else:
            raise ValueError("missing admission witness")
    return result


def verify_origin(origin,row):
    peak = longest(row["arrivals"])
    check((origin is not None) == bool(peak),"wrong origin coverage")
    if not peak:
        return
    j,_,_,start,end = peak["first"]
    s = peak["server"]["request"]
    k,other,dispatch = origin["witness"]
    check(j == origin["slot"] and 0 <= k < row["LOAD"]["completed"] and
          other > 0 and dispatch >= k*10**9//row["plan"]["rate"] and
          0 <= origin["before_ns"] == lower(s[5],other,dispatch)-start and
          origin["before_ns"]+(s[11]-s[5])*95//100 <= end-start,
          "invalid admission bound")


def verify(result,row):
    plan = row["plan"]
    check(plan["clients"] == 20 and plan["poll_workers"] == 2 and not
          any(plan.get(k) for k in ("pipeline_depth","due_sends","key_lanes","owner_window")),
          "requires fixed round-robin visits")
    n = row["LOAD"]["completed"]
    last = None
    check(0 <= result["count"] <= n and len(result["samples"]) == min(result["count"],4),
          "wrong post-send count")
    for x in result["samples"]:
        j = x["slot"]
        rank = (x["after_ns"],j)
        k,t,done = x["witness"]
        start,end = x["start"],x["finish"]
        begin = upper(x["sent"],t,done)
        peers = x["neighbors"]
        due = lambda slot: slot*10**9//plan["rate"]
        check((not last or last > rank) and 0 <= j < n and 0 <= k < n and
              due(k) <= done and due(j) <= start <= begin and
              0 < x["admit"] <= x["ready"] <= x["sent"] and
              end-begin == x["after_ns"] >= LONG and len(peers) <= 256 and
              all(0 <= p < n and due(p) <= a for p,a,b in peers) and
              [p for p,_,_ in peers] == sorted({p for p,_,_ in peers}),
              "invalid post-send example")
        measures = sweeps(j%20+1,begin,end,peers)
        check(all(x[key] == value for key,value in measures.items()),"wrong worker progress")
        last = rank
