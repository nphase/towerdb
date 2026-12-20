# SPDX-License-Identifier: BUSL-1.1
"""Match TLS endpoints, socket polls and RESP admission to the owning reactor."""
import argparse
from bisect import bisect_right
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path

from arrival_trial import cases
from durable_report import check
from endpoint_report import partition
from endpoint_trial import INBOUND, OUTBOUND
from guest_period import near_minute, predicted
import queue_clock
from read_timing import Coverage, summary, verify_summary
from step_report import COUNT, N, TICK, LIMIT

STAGES = ("setup","write","earlier","previous","between","poll","service","tls","buffer","parse","route")
MODES = ("observed","coarse","refined")


def borders(j, x, cmd, origin, c, s):
    put,sent,end,_,gap = cmd
    # The common endpoint decoder checks the lane, sequence, both
    # directions' TLS call order, positive byte counts and clock order.
    phases,_ = partition(j,c,s[:18],x,origin+sent,origin+end,False)
    prior,returned,wait,begin,parsed = s[18:]
    check(0 < prior <= returned <= s[1] and s[5] <= begin <= parsed <= x[5]
          and wait <= 10 and gap == c[4] and put == (x[2] == 2), "bad poll or parse clock")
    # The receiver can observe a request before SSL_write returns.
    # Charge the overlap just once, ending the write at that observation.
    edge = min(c[6],s[2])
    points = (c[1],c[5],edge,max(edge,prior),max(edge,returned),max(edge,s[1]),
              s[2],s[4],s[5],begin,parsed,x[5])
    check(points[-1]-points[0] == sum(phases[:7]) and
          all(a <= b for a,b in zip(points,points[1:])), "admission stage order")
    return points


def refine(ranges, marks):
    """Split earlier quiet intervals at additional observations on either endpoint."""
    marks.sort()
    result = []
    for a,b in ranges:
        i = bisect_right(marks,a)
        while i < len(marks) and marks[i] < b:
            if marks[i]-a >= LIMIT:
                result.append((a,marks[i]))
            a = marks[i]
            i += 1
        if b-a >= LIMIT:
            result.append((a,b))
    return result


@dataclass
class Poll:
    start: int
    timeout: int
    reads: int = 0
    low: bool = False
    spare: bool = False


def window(start):
    return "minute" if near_minute(start) else "short" if predicted(start) else "other"


def analyze(origin, samples, commands, arrivals, intervals, shorten):
    coverage = Coverage(intervals)
    def cost(a,b):
        return b-a-sum(y-x for x,y in coverage.within(a,b))

    last,changed = [0]*20,[0]*20
    first = dict.fromkeys(STAGES,0)
    alone = dict.fromkeys(STAGES,0)
    blocking = dict.fromkeys(STAGES,0)
    at_poll = {k:dict.fromkeys(("minute","short","other","full","low","spare"),0)
               for k in ("zero","wait")}
    before = after = 0
    reads = []
    for j,(cmd,x,(points,call)) in enumerate(zip(commands,samples,arrivals,strict=True)):
        put,sent,done,_,_ = cmd
        lane,due = j%20,origin+j*TICK
        free = max(due,last[lane])
        available = max(due,changed[lane])
        last[lane] = origin+done
        if shorten and put:
            duration = cost(free,x[16] or x[5])+cost(x[6],origin+done)
        else:
            duration = cost(free,origin+done)
        finish = available+duration
        check(available <= finish <= last[lane] and (shorten or finish == last[lane]),
              "replay changed baseline or added latency")
        changed[lane] = finish
        if put:
            continue
        reads.append(finish-due)
        if finish-due < LIMIT:
            continue
        age = available-due+cost(free,origin+sent)
        before += age >= LIMIT
        for key,a,b in zip(STAGES,points[:-1],points[1:],strict=True):
            spent = cost(a,b)
            check(spent >= 0, "negative admission time")
            if age < LIMIT <= age+spent:
                first[key] += 1
                wait = bool(call.timeout)
                blocking[key] += wait
                if key == "poll":
                    stats = at_poll["wait" if wait else "zero"]
                    stats[window(call.start)] += 1
                    stats["full"] += spent >= LIMIT
                    stats["low"] += call.low
                    stats["spare"] += call.spare
            alone[key] += spent >= LIMIT
            age += spent
        check(age+cost(x[5],origin+done) == finish-due, "lost time in admission")
        after += age < LIMIT
    return dict(get=summary(reads), quiet_ns=sum(b-a for a,b in intervals), gaps=len(intervals),
                first=first, blocking=blocking, at_poll=at_poll, alone=alone, before=before, after=after)


def poll_activity(entries, groups, clock, first):
    """Count a poll shared by several GETs once. Bound CPU using the outer P phase."""
    stats = {kind:dict.fromkeys(("calls","reads","long","covered","low","spare","minute",
                                "short","other","max_ns"),0) for kind in ("zero","wait")}
    starts = [[x[0] for x in group] for group in groups]
    other = Coverage((a,b) for a,b,*_ in clock)
    for (owner,a,b),call in entries.items():
        v = stats["wait" if call.timeout else "zero"]
        v["calls"] += 1
        v["reads"] += call.reads
        v["max_ns"] = max(v["max_ns"],b-a)
        if b-a < LIMIT:
            continue
        v["long"] += 1
        v[window(a)] += 1
        call.spare = any(y-x >= LIMIT for x,y in other.within(a,b))
        v["spare"] += call.spare
        # owners() keeps phases starting at or after the first admission.
        i = bisect_right(starts[owner],a)-1
        if i < 0:
            check(a < first or not groups[owner] or b <= groups[owner][0][0], "overlapping phase")
            continue
        start,end,cpu,kind = groups[owner][i]
        check(kind == "P" and start <= a <= b <= end, "poll outside its owner phase")
        v["covered"] += 1
        call.low = 5*cpu <= b-a
        v["low"] += call.low
    return stats


def worker_times(origin, commands, workers, clock):
    """Where did GETs already late before dispatch first cross the budget?"""
    observer = Coverage((a,b) for a,b,*_ in clock)
    history = [Coverage((a,b) for a,b,*_ in w.items) for w in workers]
    last = [origin]*20
    stats = dict.fromkeys(("prior","free","worker","shared","worker_ns","shared_ns","free_ns"),0)
    for j,(put,sent,done,_,_) in enumerate(commands):
        due,dispatch,lane = origin+j*TICK,origin+sent,j%20
        ready = max(due,last[lane])
        last[lane] = origin+done
        if put or dispatch-due < LIMIT:
            continue
        if ready-due >= LIMIT:
            stats["prior"] += 1
            continue
        duration = dispatch-ready
        gaps = list(history[j%2].within(ready,dispatch))
        worker = sum(b-a for a,b in gaps)
        shared = sum(y-x for a,b in gaps for x,y in observer.within(a,b))
        stats["free"] += 1
        stats["worker"] += 5*worker >= 4*duration
        stats["shared"] += 5*shared >= 4*duration
        stats["worker_ns"] += worker
        stats["shared_ns"] += shared
        stats["free_ns"] += duration
    return stats


def spare_times(origin, clock):
    # The pilot median lay 9.54 ms after the old phase. Keep the
    # original prediction too. The phase adjustment is exploratory.
    starts = [a for a,b,*_ in clock if origin <= a < origin+TICK*COUNT and not near_minute(a)]
    return dict(n=len(starts), old=sum(map(predicted,starts)),
                shifted=sum(predicted(a-9540000) for a in starts))


def verify_dispatch(row):
    d,z,g = row["DISPATCH"],row["GET_LATE"],row["GET_SUM"]
    total = sum(z[k] for k in ("both","combined","dispatch_only","rtt_only"))
    check(0 <= z["blocked"] <= d["after_set"]+d["after_get"] <= N
          and z["blocked"] <= total <= N and total == sum(w["late"] for w in row["windows"])
          and z["rtt_only"]+z["both"] == sum(w["slow_rtt"] for w in row["windows"])
          and d["blocked_ns"]+d["other_ns"] == g["dispatch_ns"]
          and sum(w["blocked_ns"] for w in row["windows"]) == d["blocked_ns"]
          and sum(w["other_ns"] for w in row["windows"]) == d["other_ns"]
          and z["blocked_ns"] <= min(d["blocked_ns"],z["dispatch_ns"])
          and z["dispatch_ns"] <= g["dispatch_ns"] and z["rtt_ns"] <= g["rtt_ns"]
          and g["dispatch_ns"]+g["rtt_ns"] == g["elapsed_ns"]
          and min(*d.values(),*z.values()) >= 0, "dispatch accounting")
    obs = row["spare_phase"]
    check(0 <= obs["old"] <= obs["n"] and 0 <= obs["shifted"] <= obs["n"], "wrong spare count")
    if "arrival" in row:
        r = row["arrival"]
        w = r["workers"]
        check(w["prior"]+w["free"] == z["both"]+z["dispatch_only"] == r["observed"]["before"]
              and 0 <= w["prior"] <= z["blocked"]
              and 0 <= w["shared"] <= w["worker"] <= w["free"]
              and 0 <= w["shared_ns"] <= w["worker_ns"] <= w["free_ns"] <= d["other_ns"]
              and w["free_ns"] >= w["free"], "dispatch gaps")


def record(folder, origin, samples, commands, quiet, groups, clock, workers):
    raw = (folder/"inbound").read_bytes()
    out = (folder/"outbound").read_bytes()
    check(len(raw) == COUNT*INBOUND.size and len(out) == COUNT*OUTBOUND.size, "short endpoints")
    arrivals,marks,polls = [],[],{}
    starts = [a for a,_ in quiet]
    wait = retries = early = readable = bytes_in = bytes_out = 0
    for j,(x,cmd,c,s) in enumerate(zip(samples,commands,OUTBOUND.iter_unpack(out),
                                      INBOUND.iter_unpack(raw),strict=True)):
        parts = borders(j,x,cmd,origin,c,s)
        call = None
        if not cmd[0]:
            call = polls.setdefault((x[3],s[1],s[2]),Poll(s[1],s[20]))
            check(call.timeout == s[20], "inconsistent shared poll")
            call.reads += 1
            wait += bool(s[20])
            retries += s[7] > 1
            early += c[6] > s[2]
            readable += s[3]
        arrivals.append((parts,call))
        bytes_in += c[10]
        bytes_out += c[17]
        # Include the previous socket poll, both ends and first positive
        # returns of each TLS transfer, and the final RESP parse brackets.
        for mark in (*s[1:3],*s[4:6],s[10],*s[11:13],s[17],*s[18:20],*s[21:],
                     *c[5:7],c[11],*c[12:14],c[18]):
            k = bisect_right(starts,mark)-1
            if k >= 0 and quiet[k][0] < mark < quiet[k][1]:
                marks.append(mark)
    # Fill in low-CPU and gap flags once per shared call before replay.
    stats = poll_activity(polls,groups,clock,min(x[5] for x in samples))
    return dict(inbound=sha256(raw).hexdigest(),outbound=sha256(out).hexdigest(),
                bytes_in=bytes_in,bytes_out=bytes_out,wait=wait,multi=retries,
                early=early,readable=readable,inside=len(set(marks)),
                polls=stats, workers=worker_times(origin,commands,workers,clock),
                observed=analyze(origin,samples,commands,arrivals,[],False),
                coarse=analyze(origin,samples,commands,arrivals,quiet,True),
                refined=analyze(origin,samples,commands,arrivals,refine(quiet,marks),True))


def collect(folder, mode):
    row = queue_clock.collect(folder,"timed" if mode == "arrivals" else mode,False,record)
    witness = json.loads((folder/"witness").read_bytes())
    row["spare_phase"] = spare_times(row["schedule_ns"],queue_clock.spare(witness))
    return row


def verify_arrival(row):
    d = row["arrival"]
    check(all(len(bytes.fromhex(d[k])) == 32 for k in ("inbound","outbound"))
          and min(d["bytes_in"],d["bytes_out"]) >= COUNT
          and all(0 <= d[k] <= N for k in ("multi","early","wait","readable"))
          and d["inside"] >= 0, "missing socket observations")
    check(set(d["polls"]) == {"zero","wait"}, "missing timeout classes")
    for kind,p in d["polls"].items():
        check(p["reads"] == (d["wait"] if kind == "wait" else N-d["wait"]) and
              0 <= p["low"] <= p["covered"] <= p["long"] <= p["calls"] <= p["reads"]
              and 0 <= p["spare"] <= p["long"] == p["minute"]+p["short"]+p["other"]
              and (p["max_ns"] >= LIMIT) == bool(p["long"]), "poll totals")
    for mode in MODES:
        z = d[mode]
        s = z["get"]
        verify_summary(s)
        check(s["n"] == N and 0 <= z["gaps"]*LIMIT <= z["quiet_ns"] and
              bool(z["gaps"]) == bool(z["quiet_ns"]), "wrong gap duration")
        check(all(set(z[k]) == set(STAGES) and all(type(n) is int and 0 <= n <= s["late"]
                  for n in z[k].values()) for k in ("first","alone","blocking")),
              "invalid admission totals")
        check(0 <= z["before"] <= s["late"] and 0 <= z["after"] <= s["late"]
              and z["before"]+z["after"]+sum(z["first"].values()) == s["late"]
              and all(z["blocking"][k] <= z["first"][k] for k in STAGES)
              and sum(z["blocking"].values()) <= d["wait"]
              and sum(z["first"].values())-sum(z["blocking"].values()) <= N-d["wait"],
              "missing deadline crossings")
        check(set(z["at_poll"]) == set(d["polls"]), "missing poll deadline group")
        for kind,g in z["at_poll"].items():
            n = z["blocking"]["poll"]
            if kind == "zero":
                n = z["first"]["poll"]-n
            check(g["minute"]+g["short"]+g["other"] == n and
                  all(type(v) is int and 0 <= v <= n for v in g.values()), "poll deadline totals")
    base,coarse,refined = (d[k] for k in MODES)
    check(base["get"] == row["queue"]["replay"]["observed"] and not base["gaps"]
          and coarse["get"] == row["sensitivity"]["any"]["combined"]
          and coarse["quiet_ns"] == row["sensitivity"]["any"]["ns"]
          and sum(coarse["first"].values()) == row["sensitivity"]["any"]["crossings"]["first"]["admit"],
          "wrong admission replay")
    check(refined["quiet_ns"] <= coarse["quiet_ns"] and
          all(coarse["get"][k] <= refined["get"][k] <= base["get"][k] for k in base["get"])
          and (d["inside"] or coarse == refined), "clock refinement shortened latency")


def verify(rows, pilot=False):
    schedule = [(label,"timed" if mode == "arrivals" else mode,extra)
                for label,mode,extra in cases(pilot)]
    for r,(_,mode,options) in zip(rows,schedule,strict=True):
        m = r["info"]
        check(m["poll_us"] == (int(options[1]) if options else 250) and
              m["adaptive_wake"] == m["rotate_accept"] == 1 and
              ("server_cpu" in r) != pilot and ("arrival" in r) == (mode == "timed"),
              "wrong polling setup")
        if not pilot:
            c = r["server_cpu"]
            check(c["hz"] > 0 and c["wall_ns"] >= 12*10**9 and
                  0 < c["ticks"]*10**9 <= 5*c["wall_ns"]*c["hz"], "invalid server CPU counters")
        if mode == "timed":
            verify_arrival(r)
        verify_dispatch(r)
    queue_clock.verify(rows,schedule=schedule)


def table(rows):
    yield "| Run | Build | Phase | Spin µs | CPU cores | Spare gaps ms | GET p99 ms | RTT p99 µs | SET p99 ms | Late GETs |"
    yield "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|"
    for i,r in enumerate(rows,1):
        c = r.get("server_cpu")
        cpu = f"{c['ticks']*1e9/c['hz']/c['wall_ns']:.2f}" if c else "—"
        mode = "timed" if "arrival" in r else "plain"
        phase = "center" if near_minute(r["center"]) else "offset"
        yield (f"| {i} | {mode} | {phase} | {r['info']['poll_us']:,} | {cpu} | {r['clock']['ns']/1e6:.1f} | "
               f"{r['GET']['p99_ns']/1e6:.3f} | {r['GET']['rtt_p99_ns']/1e3:.1f} | "
               f"{r['SET']['p99_ns']/1e6:.3f} | {sum(w['late'] for w in r['windows']):,} |")


def dispatch(rows):
    yield "| Run | Spin µs | Dispatch p99 µs | Late by dispatch | Late RTT | Both | Sum only | Waited for reply |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i,r in enumerate(rows,1):
        if near_minute(r["center"]):
            continue
        z = r["GET_LATE"]
        yield (f"| {i} | {r['info']['poll_us']:,} | {r['GET']['dispatch_p99_ns']/1e3:.1f} | "
               f"{z['dispatch_only']+z['both']:,} | {z['rtt_only']+z['both']:,} | "
               f"{z['both']:,} | {z['combined']:,} | {z['blocked']:,} |")


def workers(rows):
    yield "| Run | Earlier reply | Free to send | Worker gap | Also spare | Free ms | Worker ms | Shared ms |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i,d in traced(rows):
        w = d["workers"]
        yield (f"| {i} | {w['prior']:,} | {w['free']:,} | {w['worker']:,} | {w['shared']:,} | "
               f"{w['free_ns']/1e6:.2f} | {w['worker_ns']/1e6:.2f} | {w['shared_ns']/1e6:.2f} |")


def traced(rows):
    for i,r in enumerate(rows,1):
        if "arrival" in r:
            yield i,r["arrival"]


def admissions(rows):
    yield "| Run | GETs allowed to wait | Before | During | After | In poll | Poll with wait | Zero timeout | TLS receive | Parse |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i,d in traced(rows):
        z = d["coarse"]
        p = z["first"]
        b = z["blocking"]["poll"]
        yield (f"| {i} | {d['wait']:,} | {z['before']:,} | {sum(p.values()):,} | {z['after']:,} | "
               f"{p['poll']:,} | {b:,} | {p['poll']-b:,} | {p['tls']:,} | {p['parse']:,} |")


def compare(rows):
    yield "| Run | Original gaps ms | Split gaps ms | Earlier late GETs | Revised late GETs | Revised p99 ms | During admission | In poll | Wait allowed |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i,d in traced(rows):
        c,z = d["coarse"],d["refined"]
        yield (f"| {i} | {c['quiet_ns']/1e6:.2f} | {z['quiet_ns']/1e6:.2f} | {c['get']['late']:,} | "
               f"{z['get']['late']:,} | {z['get']['p99_ns']/1e6:.3f} | {sum(z['first'].values()):,} | "
               f"{z['first']['poll']:,} | {z['blocking']['poll']:,} |")


def groups(rows):
    for us in sorted({r["info"]["poll_us"] for r in rows if "arrival" in r}):
        yield us,[r["arrival"] for r in rows if "arrival" in r and r["info"]["poll_us"] == us]


def stages(rows):
    yield "| Spin µs | Replay | " + " | ".join(STAGES) + " |"
    yield "|---:|---|"+"---:|"*len(STAGES)
    for us,observations in groups(rows):
        for mode in MODES:
            counts = [sum(d[mode]["first"][k] for d in observations) for k in STAGES]
            yield f"| {us:,} | {mode} | " + " | ".join(f"{n:,}" for n in counts) + " |"


def polls(rows):
    yield "| Spin µs | Timeout | Calls | GETs | ≥250 µs | Matched | Low CPU | Spare gap | Minute | Short | Other | Longest ms |"
    yield "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for us,observations in groups(rows):
        for kind in ("zero","wait"):
            calls = [d["polls"][kind] for d in observations]
            fields = ("calls","reads","long","covered","low","spare","minute","short","other")
            line = " | ".join(f"{sum(v[k] for v in calls):,}" for k in fields)
            yield f"| {us:,} | {kind} | {line} | {max(v['max_ns'] for v in calls)/1e6:.3f} |"


def deadlines(rows):
    yield "| Spin µs | Timeout | In poll | Full budget | Low CPU | Spare gap | Minute | Short | Other |"
    yield "|---:|---|---:|---:|---:|---:|---:|---:|---:|"
    for us,observations in groups(rows):
        for kind in ("zero","wait"):
            calls = [d["refined"]["at_poll"][kind] for d in observations]
            fields = ("full","low","spare","minute","short","other")
            line = " | ".join(f"{sum(v[k] for v in calls):,}" for k in fields)
            total = sum(v[k] for v in calls for k in ("minute","short","other"))
            yield f"| {us:,} | {kind} | {total:,} | {line} |"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    rows = ([collect(args.collect/case,mode) for case,mode,_ in cases(args.pilot)]
            if args.collect else list(map(json.loads,args.results.read_text().splitlines())))
    verify(rows,args.pilot)
    if args.collect:
        for record in rows:
            print(json.dumps(record,separators=(",",":")))
    else:
        for render in (table,dispatch,workers,admissions,stages,polls,compare,deadlines):
            print("\n".join(render(rows)))
            print()
