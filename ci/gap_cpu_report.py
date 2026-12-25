# SPDX-License-Identifier: BUSL-1.1
"""Compare same-owner guest CPU, completion checks and scheduled replies during log recycling."""
import argparse
from collections import namedtuple
import gzip
import json
from pathlib import Path

from compact_report import check, table
from desktop_path import ROOT
from owner_watch import validate, validate_timing
from packed_capacity import PAGE, plan, schedule
from pulse_report import THRESHOLD, intersect
from record_packing import audit
from replay_trial import digest
from reply_floor import replay, schedule as read_prefix
from spare_clock import BUDGET, SECOND, read
from spare_report import covered, intervals, samples, union

ARCHIVE = ROOT/"docs/results/gap-cpu"
PILOTS = ("base-pilot","cpu-pilot")
FULL = ("base","cpu","cpu-repeat","base-repeat")
Gap = namedtuple("Gap","start end lower upper switches involuntary retired uncertain")


def bounds(start,end,before,after,cpu):
    """The elapsed time outside the measured interval bounds possible extra CPU."""
    check(0<before<=start<=end<=after and cpu>=0,"inverted resource samples")
    elapsed = end-start
    # Treat any inconsistent clocks as unknown, never as proof of busy work.
    if cpu>after-before:
        return 0,elapsed,True
    return max(0,cpu-(start-before)-(after-end)),min(elapsed,cpu),False


def validate_cpu(data,owners,row):
    origin = row["spare"]["origin"]
    stop = row["seconds"]*SECOND
    check(set(data)=={"records","bins","cpu"},"unexpected resource recording")
    records = data["records"]
    validate(records,4,stop)
    validate_timing(data["bins"],records,origin,stop)
    check(len(data["cpu"])==len(data["bins"])==len(owners)==4,"missing clock owner")
    out = []
    for seq,clock,record in zip(data["cpu"],owners,records,strict=True):
        check(len(seq)==len(clock) and record["marks"]>=4*clock[-1][2],"incomplete CPU or phase evidence")
        previous = None
        owner = []
        for fields,(a,b,_,r,_,prior) in zip(seq,clock,strict=True):
            check(len(fields)==10 and all(type(x) is int and x>=0 for x in fields),"bad CPU fields")
            start,end,u,c,v,i,w,d,y,j = fields
            check((start,end)==(a+origin,b+origin) and c<=d and v<=y and i<=j,
                  "wrong socket interval or counters")
            if previous is not None:
                check(all(x>=old for x,old in zip(fields,previous,strict=True)),
                      "clock or counter regressed")
                if u>=previous[6]:
                    check(all(x>=old for x,old in zip(fields[3:6],previous[7:],strict=True)),
                          "nonoverlapping samples regressed")
            previous = fields
            lo,hi,bad = bounds(start,end,u,w,d-c)
            # Include only complete service intervals, unlike the clipped
            # count used to describe the whole schedule in the first table.
            if 0<=a and b<=stop and b-a>=BUDGET:
                owner.append(Gap(a,b,lo,hi,y-v+j-i,j-i,r>prior,bad))
        out.append(owner)
    return out


def load_cpu(path,owners,row):
    check(digest(path)==row["spare"]["cpu_digest"],"changed CPU trace")
    with gzip.open(path,"rt",encoding="ascii") as f:
        data = json.load(f)
    return data,validate_cpu(data,owners,row)


def category(g):
    length = g.end-g.start
    if 10*g.upper<=length:
        return "low"
    if 10*g.lower>=9*length:
        return "high"
    return "other"


def distribution(name,events):
    rows = []
    for label,subset in (("≥250 µs",events),("≥5 ms",[g for g in events if g.end-g.start>=THRESHOLD])):
        duration = sum(g.end-g.start for g in subset)
        low = sum(g.lower for g in subset)
        high = sum(g.upper for g in subset)
        rows.append([name,label,len(subset),sum(g.uncertain for g in subset),
                     f"{duration/1e6:.3f}",f"{low/1e6:.3f}",f"{high/1e6:.3f}",
                     sum(g.switches>0 for g in subset),sum(g.involuntary>0 for g in subset)])
    return rows


def common_pauses(trace,stop):
    simultaneous = intersect([(0,stop)],trace["observer"]["gaps"])
    for worker in trace["workers"]:
        simultaneous = intersect(simultaneous,worker["gaps"])
    return simultaneous


def span_set(ranges):
    merged = union(ranges)
    return merged,[a for a,_ in merged]


def classes(name,events,common):
    out = []
    matched = span_set(common)
    for group in ("low","other","high"):
        subset = [g for g in events if category(g)==group]
        span = sum(g.end-g.start for g in subset)
        shared = sum(covered(*matched,g.start,g.end) for g in subset)
        out.append([name,group,len(subset),sum(g.end-g.start>=THRESHOLD for g in subset),
                    f"{span/1e6:.3f}",f"{shared/1e6:.3f}",sum(g.retired for g in subset),
                    sum(g.involuntary>0 for g in subset)])
    return out


def phase_rows(name,owners,data,common):
    """Only credit the phase of the same owner. Count shared time separately."""
    shared = span_set(common)
    out = []
    for group in ("low","other","high"):
        count = simultaneous = 0
        major = [0]*4
        for owner,rec in zip(owners,data["records"],strict=True):
            phases = [span_set((a,b) for k,a,b,_ in rec["phases"] if k==code) for code in "AIPS"]
            for g in owner:
                elapsed = g.end-g.start
                if elapsed<THRESHOLD or category(g)!=group:
                    continue
                count += 1
                simultaneous += 2*covered(*shared,g.start,g.end)>elapsed
                for i,spans in enumerate(phases):
                    major[i] += 2*covered(*spans,g.start,g.end)>elapsed
        check(count>=sum(major),"inconsistent phase attribution")
        out.append([name,group,count,*major,count-sum(major),simultaneous])
    return out


def completions(name,bins):
    totals = [sum(values) for values in zip(*(row for owner in bins for row in owner),strict=True)]
    rows = []
    for j,op in enumerate("RWF"):
        count,late,wide,slow = totals[4*j:4*j+4]
        rows.append([name,op,len(bins[0]),count,late,late-wide,wide,slow])
    return rows


def io_rows(name,owners,data,stop):
    rows = []
    for op in "RWF":
        count = frequent = slow = low = high = idle = 0
        for owner,rec in zip(owners,data["records"],strict=True):
            low_cost = span_set((g.start,g.end) for g in owner if category(g)=="low")
            high_cost = span_set((g.start,g.end) for g in owner if category(g)=="high")
            polls = span_set((a,b) for kind,a,b,_ in rec["phases"] if kind=="P")
            for kind,a,b,_,end,gap in rec["io"]:
                if kind!=op or a<0 or b>stop:
                    continue
                count += 1
                frequent += gap<BUDGET
                if gap>=THRESHOLD:
                    slow += 1
                    low += 2*covered(*low_cost,end-gap,end)>gap
                    high += 2*covered(*high_cost,end-gap,end)>gap
                    idle += 2*covered(*polls,end-gap,end)>gap
        rows.append([name,op,count,frequent,slow,low,high,idle])
    return rows


def replay_overlaps(prefix,exchanges,selected):
    """Subtract only actual intersections. Keep every remaining nanosecond."""
    spans = span_set(selected)
    costs = []
    total = saved = 0
    for slot,start,end in exchanges:
        length = end-start
        delta = covered(*spans,start,end)
        check(0<=delta<=length,"bad interval subtraction")
        total += length
        saved += delta
        if length>delta:
            costs.append((slot,length-delta))
    late,tail = replay(prefix,costs,minimum=1)
    return [total,saved,late,tail]


def diagnose(name,prefix,owners,data,trace,stop):
    all_events = [g for owner in owners for g in owner]
    common = common_pauses(trace,stop)
    exchanges = [(slot,sent,end) for slot,_,sent,end,*_ in trace["exchanges"]
                 if 0<=sent and end<=stop and end-sent>=THRESHOLD]
    commands = [e for record in data["records"] for e in record["io"] if 0<=e[1] and e[2]<=stop]
    options = [("None",[]),("Client pauses",common)]
    for key,label in (("low","Low CPU"),("high","High CPU"),("other","Other CPU")):
        options.append((label,[(g.start,g.end) for g in all_events if category(g)==key]))
    service = [(g.start,g.end) for g in all_events]
    advance = [(a,b) for rec in data["records"] for k,a,b,_ in rec["phases"]
               if k=="A" and 0<=a and b<=stop]
    slow = [(a,b) for _,a,b,*_ in commands]
    frequent = [(a,b) for _,a,b,_,_,gap in commands if gap<BUDGET]
    wide = [(a,b) for _,a,b,_,_,gap in commands if gap>=BUDGET]
    longest = [(end-gap,end) for _,_,_,_,end,gap in commands if gap>=BUDGET]
    options.extend([("Service under 5 ms",[(a,b) for a,b in service if b-a<THRESHOLD]),
                    ("Service ≥5 ms",[(a,b) for a,b in service if b-a>=THRESHOLD]),
                    ("All service gaps",service),("Advance ≥5 ms",advance),
                    ("Frequent checks",frequent),("Longest check gap",longest),
                    ("I/O with a check gap ≥250 µs",wide),("All I/O ≥5 ms",slow),
                    ("Service + client",service+common),("Service + client + frequent",service+common+frequent),
                    ("Service + client + all slow I/O",service+common+slow)])
    out,results = [],{}
    for label,selected in options:
        total,saved,late,tail = replay_overlaps(prefix,exchanges,selected)
        results[label] = (total-saved,late,tail)
        out.append([name,label,f"{total/1e9:.3f}",f"{saved/1e9:.3f}",late,tail])
    for parent,children in (
            ("None",results),
            ("Frequent checks",["All I/O ≥5 ms","Service + client + frequent"]),
            ("Longest check gap",["I/O with a check gap ≥250 µs"]),
            ("I/O with a check gap ≥250 µs",["All I/O ≥5 ms"]),
            ("All I/O ≥5 ms",["Service + client + all slow I/O"]),
            ("Client pauses",["Service + client"]),
            ("All service gaps",["Service + client"]),
            ("Service + client",["Service + client + frequent"]),
            ("Service + client + frequent",["Service + client + all slow I/O"])):
        for child in children:
            check(all(x>=y for x,y in zip(results[parent],results[child],strict=True)),
                  "subtracting time increased delays")
    return (distribution(name,all_events),classes(name,all_events,common),phase_rows(name,owners,data,common),
            completions(name,data["bins"]),io_rows(name,owners,data,stop),out)


def report(counter,folder=ARCHIVE,*,pilots_only=False):
    plans,history,runs = {},{},{}
    trials,clock,groups,phases,counts,storage,reply,recovery = [],[],[],[],[],[],[],[]
    builds = None
    earliest = 0
    for name in PILOTS if pilots_only else PILOTS+FULL:
        pilot = name in PILOTS
        measured = name.startswith("cpu")
        if pilot not in plans:
            expected = plan(counter,pilot,pack_appends=True,population=None if pilot else "spare")
            seconds = 5 if pilot else 150
            plans[pilot] = expected,read_prefix(rounds=seconds*1000)
        expected,prefix = plans[pilot]
        row = json.loads((folder/(name+".json")).read_text())
        path = folder/(name+".txt.gz")
        log = schedule(path)
        m = audit(row,expected,log,"records-pilot" if pilot else "records",spare="narrow")
        v,q,meta = row["verified"],row["settlement"],row["spare"]
        if builds is None:
            builds = row["binaries"]
        evidence = (v["digest"],v["history"],m["values"],row["append"]["preload"])
        check(meta["layout"]=="narrow" and ("cpu_digest" in meta)==measured
              and row["binaries"]==builds and history.setdefault(pilot,evidence)==evidence
              and meta["begin"]>=earliest,"different settings, histories or run order")
        earliest = meta["end"]+q["elapsed_ns"]+row["ready_ns"]+row["verify_ns"]
        owners = read(folder/(name+".gaps.gz"),row)
        stop = row["seconds"]*SECOND
        gaps = intervals(owners,stop)
        net = m["retired"]-m["moved"]
        min_spans = min(o["ring_retired_pages"] for o in row["loaded"])/(row["pages"]-514)
        check(pilot or min_spans>=2,"missing log reuse")
        d = v["deadlines"]
        check(sum(p[-1] for p in prefix)==d["gets"],"wrong arrival pattern")
        timing = v["timing"]
        wait = timing["blocked_ns"]
        check(wait+timing["other_ns"]==timing["dispatch_ns"]>0,"incorrect GET dispatch breakdown")
        trials.append([name,len(gaps),sum(b-a>=THRESHOLD for a,b,_ in gaps),v["late_gets"],
                       v["no_prior_wait"]["late_lower"],f'{100*wait/timing["dispatch_ns"]:.3f}%',
                       f'{v["get_p99_ns"]/1e6:.3f}',f'{timing["rtt_p99_ns"]/1e6:.3f}',f'{d["set_p99_ns"]/1e6:.3f}'])
        recovery.append([name,d["gets"],v["commands"]-d["gets"],f'{min_spans:.2f}',
                         f'{m["moved"]/net:.2f}',m["written"]*PAGE,
                         m["wraps"],f'{row["ready_ns"]/1e9:.3f}',v["checked"]])
        if measured:
            data,costs = load_cpu(folder/(name+".cpu.gz"),owners,row)
            _,trace = samples(path)
            dist,types,phase,timing,io,replays = diagnose(name,prefix,costs,data,trace,stop)
            check(replays[0][-2]<=v["late_gets"],"replay exceeds measured misses")
            clock.extend(dist)
            groups.extend(types)
            if not pilot or pilots_only:
                phases.extend(phase)
                counts.extend(timing)
                storage.extend(io)
                reply.extend(replays)
        runs[name] = row,owners,m
    table(["Run","Gaps ≥250 µs","Gaps ≥5 ms","Late GETs","Late without prior wait","Blocked share",
           "GET p99 ms","Reply p99 ms","SET p99 ms"],trials)
    table(["Run","Service gaps","Count","Inconsistent","Elapsed ms","Min CPU ms","Max CPU ms",
           "Any switch","Involuntary"],clock)
    table(["Run","CPU","Gaps","≥5 ms","Elapsed ms","Shared ms","With retirement","Involuntary"],groups)
    table(["Run","CPU","≥5 ms","Advance","Inbox","Poll","Sockets","Unassigned","Shared"],phases)
    table(["Run","Op","Seconds","Completions","≥250 µs","Frequent checks","Check gap ≥250 µs","≥5 ms"],counts)
    table(["Run","Op","I/O ≥5 ms","Frequent checks","Check gap ≥5 ms","Low CPU","High CPU","Poll phase"],storage)
    table(["Run","Overlap removed","Reply s","Removed s","Late GETs","GETs ≥47,185,920 ns"],reply)
    table(["Run","GETs","SETs","Min spans","Copies/freed","Update bytes","Wraps","Ready s","Verified"],recovery)
    return runs


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counter",help="path to packed_pages")
    parser.add_argument("--folder",type=Path,default=ARCHIVE)
    parser.add_argument("--pilots-only",action="store_true")
    args = parser.parse_args()
    report(args.counter,args.folder,pilots_only=args.pilots_only)
