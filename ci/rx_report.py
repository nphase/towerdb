# SPDX-License-Identifier: BUSL-1.1
"""Separate Linux software receive time from TLS socket handling on a common host."""
import argparse
from hashlib import sha256
from itertools import accumulate
import json
from pathlib import Path

from arrival_clocks import Poll, borders, poll_activity, spare_times, verify_dispatch
from durable_report import check
from endpoint_trial import OUTBOUND, RX_INBOUND
from pcie_trace import later_wait
import queue_clock
from read_timing import Coverage, summary, verify_summary
from rx_trial import cases
from step_report import COUNT, N, TICK, LIMIT, ORIGINAL

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/docker-rx-clock.jsonl"
MODES = ("observed", "short", "long", "admission", "owner", "reply", "server")
OWNER = ("inbound", "get_queue", "read", "set_queue", "publish", "read_and_set_queue")
STAGES = ("prior", "dispatch", "setup", "to_kernel", "before_poll", "in_poll", "unknown",
          "service", "peek", "tls_parse", "owner", "reply")
STATUS = ("ok", "missing", "partial", "order")
GUARD = 1000  # widen both sides by one microsecond after clock calibration


def calibrate(rows):
    """Intersect all two-sided brackets. Reject a wall clock discontinuity."""
    low, high = 0, 1 << 64
    for s in rows:
        begin, before, wall, after = s[23:27]
        check(s[2] <= begin <= before <= after <= s[4] and wall > after, "bad peek clocks")
        low, high = max(low, wall-after), min(high, wall-before)
    check(0 < low <= high and high-low <= GUARD, "inconsistent realtime offset")
    return low, high


def interval(c, s, offset):
    """Only use a fully queued, single-call, poll-driven TLS record."""
    kernel, queued, consumed = s[27:]
    if not kernel:
        return "missing", None
    if s[3] != 1 or s[7] != 1 or not 0 < queued == consumed < 16384:
        return "partial", None
    a = max(c[5], kernel-offset[1]-GUARD)
    b = min(s[2], kernel-offset[0]+GUARD)
    return ("order", None) if a > b else ("ok", (a,b))


def crossing(deadline, free, c, s, x, times):
    if free >= deadline:
        return "prior"
    if c[1] >= deadline:
        return "dispatch"
    if c[5] >= deadline:
        return "setup"
    if s[2] >= deadline:
        if times is None or times[0] < deadline <= times[1]:
            return "unknown"
        if times[0] >= deadline:
            return "to_kernel"
        return "before_poll" if s[1] >= deadline else "in_poll"
    if s[23] >= deadline:
        return "service"
    if s[4] >= deadline:
        return "peek"
    if x[5] >= deadline:
        return "tls_parse"
    return "owner" if x[11] >= deadline else "reply"


def state_bounds(charge, start, end, length):
    # At any time during this earlier SET, the number of later arrivals
    # waiting for it can only increase. Pack the measured time at each end.
    check(0 <= length <= end-start, "state exceeds queue time")
    return charge(start,start+length),charge(end-length,end)


class Blocked:
    """Partition the entire earlier-reply wait of GETs reaching the SSD threshold."""
    stages = ("dispatch", "write", "rx", "receive", "inbound", "queue", "prepare", "data",
              "flush", "descriptor", "final", "decode", "handoff", "send", "verify")

    def __init__(self, origin, commands):
        self.arrivals = [[] for _ in range(20)]
        self.result = dict(GET=dict.fromkeys(self.stages,0), SET=dict.fromkeys(self.stages,0),
                           n=0, elapsed=0, blocked=0, spare=0,
                           states={k:[0,0] for k in ("cleanup","publish","probe","readers","other")})
        for j,(put,_,end,_,_) in enumerate(commands):
            elapsed = end-j*TICK
            if not put and elapsed >= ORIGINAL:
                self.arrivals[j%20].append(origin+j*TICK)
                self.result["n"] += 1
                self.result["elapsed"] += elapsed
        self.sums = [list(accumulate(a,initial=0)) for a in self.arrivals]

    def add(self, j, put, due, free, c, s, x, finish, minimum, witness):
        if not put and finish-due >= ORIGINAL:
            self.result["blocked"] += free-due
        lane = j%20
        arrivals = self.arrivals[lane]
        if not arrivals or finish <= due+20*TICK:
            return
        def charge(a,b):
            return later_wait(arrivals,self.sums[lane],due,a,b)
        # Clip the end of a server write at the client's first plaintext.
        # Unmatched RX stamps get zero confirmed gap and stay in "write".
        submit, data = x[7] or x[11], x[8] or x[11]
        points = (free,c[1],s[2]-minimum,s[2],x[5],x[16] or x[5],x[6],submit,data,
                  x[9] or data,x[10] or data,x[11] if put else data,x[11],s[11],
                  min(s[12],c[18]),finish)
        bucket = self.result["SET" if put else "GET"]
        for name,a,b in zip(self.stages,points[:-1],points[1:],strict=True):
            check(a <= b, "overlapping blocked stages")
            bucket[name] += charge(a,b)
        self.result["spare"] += sum(charge(a,b) for a,b in witness.within(free,finish))
        if put:
            t = queue_clock.partition(x)
            start,issue = x[25] or x[6],x[6]
            for name,length in zip(("cleanup","publish","probe","readers","other"),
                                   (t[4]+t[5],t[0]+t[1],t[2]+t[3],t[8],sum(t[6:8])+sum(t[9:-1])),
                                   strict=True):
                lo,hi = state_bounds(charge,start,issue,length)
                if name == "other":
                    dispatch = charge(x[16] or x[5],start)
                    lo,hi = lo+dispatch,hi+dispatch
                self.result["states"][name][0] += lo
                self.result["states"][name][1] += hi

def record(folder, origin, samples, commands, quiet, groups, clock, workers):
    raw, out = [(folder/name).read_bytes() for name in ("inbound", "outbound")]
    check(len(raw) == COUNT*RX_INBOUND.size and len(out) == COUNT*OUTBOUND.size, "short endpoints")
    offset = calibrate(RX_INBOUND.iter_unpack(raw))
    blocked = Blocked(origin, commands)
    witness = Coverage((a,b) for a,b,*_ in clock)
    last = [0]*20
    exchanges = []
    status = dict.fromkeys(STATUS, 0)
    counts = {k:dict.fromkeys(STAGES, 0) for k in ("late", "extreme")}
    gaps, peeks = [], []
    waiting = before = spare = alone = maximum = 0
    polls = {}
    time_before = time_poll = 0
    worst = None
    for j,(x,cmd,c,s) in enumerate(zip(samples,commands,OUTBOUND.iter_unpack(out),
                                        RX_INBOUND.iter_unpack(raw),strict=True)):
        borders(j, x, cmd, origin, c, s[:23])
        put, sent, end, _, _ = cmd
        due = origin+j*TICK
        free = max(due,last[j%20])
        finish = origin+end
        last[j%20] = finish
        kind, times = interval(c, s, offset)
        status[kind] += 1
        minimum = s[2]-times[1] if times else 0
        maximum_possible = s[2]-(times[0] if times else c[5])
        admitted, ready = x[5], x[11]
        previous = origin+sent
        check(free <= previous <= c[5] <= s[2] <= admitted <= ready <= finish, "invalid exchange")
        dequeued = x[16] or admitted
        queued = x[6]-dequeued
        read = 0 if put else x[8]-x[7]
        reductions = (0,minimum,maximum_possible,admitted-previous,ready-admitted,
                      finish-ready,ready-previous,dequeued-admitted,0 if put else queued,
                      read,queued if put else 0,ready-x[7] if put else 0,queued if put else read)
        exchanges.append((put,finish-free,end,reductions))
        blocked.add(j,put,due,free,c,s,x,finish,minimum,witness)
        if put:
            continue
        peeks.append(s[4]-s[23])
        if times:
            gaps.append(minimum)
        for k,limit in (("late", LIMIT), ("extreme", ORIGINAL)):
            if finish-due >= limit:
                counts[k][crossing(due+limit, free, c, s, x, times)] += 1
        if minimum >= LIMIT:
            start = max(s[1],times[1])
            time_before += start-times[1]
            time_poll += s[2]-start
            if s[2]-start >= LIMIT:
                call = polls.setdefault((x[3],s[1],s[2]), Poll(s[1],s[20]))
                check(call.timeout == s[20], "inconsistent poll flags")
                call.reads += 1
            waiting += bool(s[20])
            before += s[1]-times[1] >= LIMIT
            joint = sum(b-a for a,b in witness.within(times[1],s[2]))
            alone += joint == 0
            spare += joint
        if minimum > maximum:
            maximum = minimum
            worst = dict(slot=j, origin=x[3], owner=x[4], wait_ms=s[20],
                         due=due, dispatch=c[1], write=c[5], low=times[0], high=times[1],
                         poll=s[1], returned=s[2], peek=s[23], read=s[4], admitted=admitted,
                         ready=ready, finish=finish, queued=s[28], consumed=s[29])
    return dict(inbound=sha256(raw).hexdigest(),outbound=sha256(out).hexdigest(),
                offset=offset,status=status,first=counts,minimum=summary(gaps),peek=summary(peeks),
                blocking=blocked.result,
                sleeping=waiting,before=before,no_spare=alone,spare_ns=spare,worst=worst,
                pre_ns=time_before,poll_ns=time_poll,
                polls=poll_activity(polls,groups,clock,min(x[5] for x in samples)),
                replay=queue_clock.replay(exchanges, MODES+OWNER))


def collect(folder, mode, endpoints=record):
    r = queue_clock.collect(folder, "timed" if mode == "rx" else mode, False, endpoints)
    if "arrival" in r:
        r["rx"] = r.pop("arrival")
    witness = json.loads((folder/"witness").read_bytes())
    r["spare_phase"] = spare_times(r["schedule_ns"],queue_clock.spare(witness))
    return r


def verify_rx(r):
    v = r["rx"]
    base = r["queue"]["replay"]["observed"]
    status, first, gap, peek = v["status"], v["first"], v["minimum"], v["peek"]
    low, high = v["offset"]
    check(0 < low <= high <= low+GUARD and
          all(len(bytes.fromhex(v[k])) == 32 for k in ("inbound","outbound")) and
          set(status) == set(STATUS) and all(type(n) is int and n >= 0 for n in status.values()) and
          sum(status.values()) == COUNT and status["ok"] >= COUNT*99//100, "missing kernel clocks")
    check(set(first) == {"late", "extreme"}, "missing thresholds")
    for key, d in first.items():
        check(set(d) == set(STAGES) and all(type(n) is int and n >= 0 for n in d.values())
              and sum(d.values()) == base[key], "wrong deadline count")
    z = r["GET_LATE"]
    t = v["blocking"]
    check(t["n"] == base["extreme"] and t["n"]*ORIGINAL <= t["elapsed"] <= base["total_ns"] and
          0 <= t["spare"] <= t["blocked"] <= min(t["elapsed"],z["blocked_ns"]) and
          first["extreme"]["prior"]*ORIGINAL <= t["blocked"] and
          all(set(t[op]) == set(Blocked.stages) and min(t[op].values()) >= 0 for op in ("GET","SET")) and
          not (t["GET"]["flush"] or t["GET"]["descriptor"] or t["GET"]["final"] or t["SET"]["decode"])
          and t["blocked"] == sum(t["GET"].values())+sum(t["SET"].values()), "unbalanced earlier replies")
    check(first["late"]["prior"] + first["late"]["dispatch"] == z["both"] + z["dispatch_only"],
          "late dispatch mismatch")
    verify_summary(gap)
    verify_summary(peek)
    n = gap["late"]
    total = v["pre_ns"] + v["poll_ns"]
    check(status["ok"]-(COUNT-N) <= gap["n"] <= min(status["ok"], N) and peek["n"] == N and
          0 <= v["sleeping"] <= n and 0 <= v["before"] <= n and 0 <= v["no_spare"] <= n and
          0 <= v["spare_ns"] <= total <= gap["total_ns"] and
          0 <= v["before"]*LIMIT <= v["pre_ns"] and n*LIMIT <= total, "invalid receive cost")
    polls = v["polls"]
    for stats in polls.values():
        check(0 <= stats["low"] <= stats["covered"] <= stats["long"] == stats["calls"] <= stats["reads"]
              and 0 <= stats["spare"] <= stats["calls"] and
              stats["minute"]+stats["short"]+stats["other"] == stats["long"], "wrong poll attribution")
    check(0 <= polls["wait"]["reads"] <= v["sleeping"] and
          0 <= polls["zero"]["reads"] <= n-v["sleeping"] and
          sum(p["reads"] for p in polls.values())*LIMIT <= v["poll_ns"], "wrong poll time")
    w = v["worst"]
    if gap["max_ns"]:
        check(0 <= w["slot"] < COUNT and 0 <= w["owner"] < 4 and 0 <= w["origin"] < 4 and
              w["due"] == r["schedule_ns"]+w["slot"]*TICK and
              w["due"] <= w["dispatch"] <= w["write"] <= w["low"] <= w["high"] <= w["returned"] and
              w["returned"]-w["high"] == gap["max_ns"] and w["high"]-w["low"] <= 3*GUARD and
              w["poll"] <= w["returned"] <= w["peek"] <= w["read"] <= w["admitted"] <= w["ready"]
              <= w["finish"] and 0 < w["queued"] == w["consumed"] < 16384, "bad worst exchange")
    else:
        check(w is None, "phantom maximum")
    replay = v["replay"]
    states = t["states"]
    q = t["SET"]["queue"]
    check(set(states) == {"cleanup","publish","probe","readers","other"} and
          all(0 <= lo <= hi <= q for lo,hi in states.values()) and
          sum(lo for lo,_ in states.values()) <= q <= sum(hi for _,hi in states.values()),
          "invalid weighted queue bounds")
    check(set(replay) == set(MODES+OWNER) and replay["observed"] == base, "changed baseline")
    for s in replay.values():
        verify_summary(s)
        check(s["n"] == N, "missing replay requests")
    for key in base:
        b = {m:d[key] for m,d in replay.items()}
        check(b["server"] <= b["admission"] <= b["long"] <= b["short"] <= b["observed"]
              and b["server"] <= b["owner"] <= b["observed"] and b["reply"] <= b["observed"],
              "replay increased latency")
        check(all(b["owner"] <= b[k] <= b["observed"] for k in OWNER)
              and b["read_and_set_queue"] <= min(b["read"],b["set_queue"])
              and b["set_queue"] == r["queue"]["replay"]["queue"][key],
              "inconsistent owner replay")


def verify(rows, trials=cases):
    schedule = [(case,"timed" if mode == "rx" else mode,flags) for case,mode,flags in trials()]
    queue_clock.verify(rows, schedule=schedule)
    for row, (_,mode,_) in zip(rows,schedule,strict=True):
        m, cpu = row["info"], row["server_cpu"]
        check(m["poll_us"] == 250 and m["adaptive_wake"] == m["rotate_accept"] == 1 and
              ("rx" in row) == (mode == "timed") and 0 < cpu["ticks"]*10**9 <= 5*cpu["wall_ns"]*cpu["hz"]
              and cpu["wall_ns"] >= 12*10**9, "wrong rx trial")
        verify_dispatch(row)
        if mode == "timed":
            verify_rx(row)


def report(rows):
    from compact_report import table
    traces = [(i,r["rx"]) for i,r in enumerate(rows,1) if "rx" in r]

    def ms(ns):
        return f"{ns/1e6:.3f}"

    table(["Run","Build","Phase","Spare gaps ms","GET p99 ms","RTT p99 ms","SET p99 ms",
           "Late GETs","Backlog","Recovered"],
          [(i,"RX" if "rx" in r else "Plain","Center" if i%2 else "Offset",ms(r["clock"]["ns"]),
            ms(r["GET"]["p99_ns"]),ms(r["GET"]["rtt_p99_ns"]),ms(r["SET"]["p99_ns"]),
            sum(w["late"] for w in r["windows"]),COUNT-r["LOAD"]["in_window"],r["checked"])
           for i,r in enumerate(rows,1)])
    table(["Run","Matched requests","Probe p99 µs","Gap p99 µs","Max gap ms","Gaps ≥250 µs",
           "Before poll","In poll","No spare overlap"],
          [(i,v["status"]["ok"],f'{v["peek"]["p99_ns"]/1000:.2f}',f'{v["minimum"]["p99_ns"]/1000:.2f}',
            ms(v["minimum"]["max_ns"]),v["minimum"]["late"],v["before"],
            sum(p["reads"] for p in v["polls"].values()),v["no_spare"]) for i,v in traces])
    table(["Run","Threshold","Prior","Dispatch","To stamp","Before poll","In poll","Unknown",
           "Service","Probe","TLS and parse","Owner","Reply"],
          [(i,threshold,d["prior"],d["dispatch"]+d["setup"],d["to_kernel"],d["before_poll"],d["in_poll"],
            d["unknown"],d["service"],d["peek"],d["tls_parse"],d["owner"],d["reply"])
           for i,v in traces for key,threshold in [("late","250 µs"),("extreme","47.186 ms")]
           for d in [v["first"][key]]])
    table(["Run","Observed","Short gap","Long gap","Admission","Owner","Reply","Admission and owner"],
          [(i,*(ms(v["replay"][k]["p99_ns"]) for k in MODES)) for i,v in traces])
    table(["Run","Inbound","GET queue","GET read","SET queue","Publication","GET read and SET queue",
           "Cleanup in SET queue"],
          [(i,*(ms(v["replay"][k]["p99_ns"]) for k in OWNER),
            ms(rows[i-1]["queue"]["replay"]["cleanup"]["p99_ns"])) for i,v in traces])
    def pct(n,d):
        return f"{100*n/d:.2f}%" if d else "—"

    table(["Run","GETs ≥47.186 ms","Prior wait s","Of elapsed","Spare overlap","Behind GET",
           "Behind SET","RX gap","GET read","SET queue","Cleanup share of SET queue"],
          [(i,t["n"],f'{d/1e9:,.3f}',pct(d,t["elapsed"]),pct(t["spare"],d),pct(sum(g.values()),d),
            pct(sum(s.values()),d),pct(g["rx"]+s["rx"],d),pct(g["data"],d),pct(s["queue"],d),
            " to ".join(pct(n,s["queue"]) for n in t["states"]["cleanup"]))
           for i,v in traces for t in [v["blocking"]] if t["n"]
           for d,g,s in [(t["blocked"],t["GET"],t["SET"])]])

    table(["Run","Slot","Socket owner","Key owner","Prior to dispatch ms","To stamp ms",
           "Before poll ms","In poll ms","To admission ms","Owner ms","Reply ms"],
          [(i,x["slot"],x["origin"],x["owner"],ms(x["dispatch"]-x["due"]),ms(x["high"]-x["dispatch"]),
            ms(max(x["poll"]-x["high"],0)),ms(x["returned"]-max(x["poll"],x["high"])),
            ms(x["admitted"]-x["returned"]),ms(x["ready"]-x["admitted"]),ms(x["finish"]-x["ready"]))
           for i,v in traces for x in [v["worst"]] if x])


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    options = cli.add_mutually_exclusive_group()
    options.add_argument("--collect", type=Path)
    options.add_argument("--results", type=Path, default=ARCHIVE)
    args = cli.parse_args()
    if args.collect:
        for case, mode, _ in cases():
            print(json.dumps(collect(args.collect/case,mode),sort_keys=True),flush=True)
    else:
        rows = [json.loads(line) for line in args.results.read_text().splitlines()]
        verify(rows)
        report(rows)
