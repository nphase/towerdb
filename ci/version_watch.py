# SPDX-License-Identifier: BUSL-1.1
"""Check serial queues without allocating a record per scheduled request."""
from cache_schedule import generator
from durable_report import check
from pulse_report import SECOND, THRESHOLD, verify_progress


def read_schedule(lanes,keys=0):
    """Look up read/write choices in increasing slot order on each lane."""
    generators = [generator(42+i) for i in range(lanes)]
    drawn = [-1]*lanes
    is_get = [False]*lanes

    def read(slot):
        # Large populations consume two words per key. Hot set selection has
        # a separate generator. The last follower may start the next chain.
        lane = slot%lanes
        check(drawn[lane] <= slot//lanes,"out of order socket history")
        rng = generators[lane]
        while drawn[lane]<slot//lanes:
            rng(32)
            if keys >= 1<<32:
                rng(32)
            is_get[lane] = rng(32)%100 < 85
            drawn[lane] += 1
        return is_get[lane]

    return read


def verify_chains(plan, watch, rows, late):
    """Reconstruct read/write choices only as far as each lane's last chain."""
    verify_progress(plan,watch)
    lanes,rate = plan["clients"],plan["rate"]
    n = rate*plan["seconds"]
    finish = plan["seconds"]*SECOND+rows["LOAD"]["drain_ns"]
    read = read_schedule(lanes,plan.get("keys",0))
    previous,reads,blocked,long_reads = -1,0,0,0
    horizons = [-1]*lanes
    prior = [0]*lanes
    for event in watch["exchanges"]:
        check(len(event)==7 and all(type(v) is int and v>=0 for v in event),"invalid exchange fields")
        slot,ready,sent,end,followers,reported,wait = event
        lane = slot%lanes
        record = watch["workers"][lane%plan["poll_workers"]]
        due = slot*SECOND//rate
        last = slot+followers*lanes
        check(previous < slot <= last < n and slot >= horizons[lane] and
              max(due,prior[lane]) <= ready <= sent <= end <= min(finish,record["last"]) and
              (slot >= lanes or ready==due) and record["first"] <= sent and
              (slot != horizons[lane] or ready>due) and end-ready >= THRESHOLD and
              bool(followers)==(slot+lanes < n and end>(slot+lanes)*SECOND//rate),
              "invalid versioned slow exchange")
        get = read(slot)
        long_reads += get
        check(end-due <= rows["GET" if get else "SET"]["max_ns"],"slow exchange exceeds maximum")
        required = eligible = minimum = 0
        for j in range(slot+lanes,last+1,lanes):
            if read(j):
                eligible += 1
                delay = end-j*SECOND//rate
                if delay >= 250000:
                    required += 1
                    minimum += delay
        check(required <= reported <= eligible and minimum+reported-required <= wait <=
              reported*rows["GET"]["max_ns"],"invalid versioned follower totals")
        previous,horizons[lane],prior[lane] = slot,last,end
        reads += reported
        blocked += wait
    dispatch = rows["DISPATCH"]
    check(reads <= min(late,dispatch["after_get"]+dispatch["after_set"]) and
          long_reads <= late and blocked <= dispatch["blocked_ns"],"impossible watch totals")
    return dict(phase_ns=watch["phase_ns"],exchanges=len(watch["exchanges"]),get_exchanges=long_reads,
                late_followers=reads,wait_ns=blocked)
