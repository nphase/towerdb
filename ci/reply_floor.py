# SPDX-License-Identifier: BUSL-1.1
"""Replay only recorded reply intervals on otherwise instantaneous serial connections."""
from array import array
import gzip
import hashlib
import json

from compact_report import check, table
from desktop_path import ROOT
from protect_report import FLOOR
from pulse_report import SECOND, THRESHOLD, classify, overlaps
from stream_check import TARGET_NS, fields
from version_watch import read_schedule, verify_chains

SERIES = (
    ("record-packing", ("groups","records","records-repeat","groups-repeat")),
    ("append-packing", ("control","packed","packed-repeat","control-repeat","small","expanded","sparse")),
)
LANES, RATE, SECONDS = 16, 16000, 60
STEP = SECOND//RATE


def schedule(lanes=LANES, rounds=SECONDS*RATE//LANES):
    """Number of reads strictly before each position on each socket."""
    read = read_schedule(lanes)
    rows = []
    for lane in range(lanes):
        prefix = array("I",[0])
        for slot in range(lane,rounds*lanes,lanes):
            prefix.append(prefix[-1]+read(slot))
        rows.append(prefix)
    return rows


def replay(prefix,events,step=STEP,*,minimum=THRESHOLD):
    """Every omitted exchange takes zero time, including previously queued ones."""
    lanes = len(prefix)
    period = lanes*step
    last = [-1]*lanes
    finish = [0]*lanes
    counts = [0,0]

    def charge(lane, stop):
        # Until the next retained slot the completion can be no later
        # than the previous finish or the new due time, whichever is later.
        start = last[lane]
        if start<0:
            return
        for i,budget in enumerate((TARGET_NS,FLOOR)):
            end = min(stop,(finish[lane]-budget-lane*step)//period+1)
            if end>start:
                counts[i] += prefix[lane][end]-prefix[lane][start]

    for slot,duration in events:
        pos,lane = divmod(slot,lanes)
        check(last[lane]<pos<len(prefix[lane])-1 and duration>=minimum>0,"invalid reply or order")
        charge(lane,pos)
        last[lane] = pos
        finish[lane] = max(slot*step,finish[lane])+duration
    for lane,row in enumerate(prefix):
        charge(lane,len(row)-1)
    return tuple(counts)


def load(folder,name):
    row = json.loads((folder/(name+".json")).read_text())
    digest = hashlib.sha256()
    stats = {}
    trace = None
    with gzip.open(folder/(name+".txt.gz"),"rb") as src:
        line = next(src)
        digest.update(line)
        plan = fields(line.decode("ascii").split())
        for line in src:
            digest.update(line)
            if line.startswith(b"WATCH "):
                check(trace is None,"duplicate watch")
                trace = json.loads(line[6:])
            elif line.startswith((b"GET ",b"SET ",b"DISPATCH ",b"LOAD ")):
                key,*parts = line.decode("ascii").split()
                check(key not in stats,"duplicate counters")
                stats[key] = fields(parts)
    v = row["verified"]
    check(trace and digest.hexdigest()==row["stream_sha256"] and plan["keys"]==row["keys"]<2**32
          and "hot_keys" not in plan and plan["version_mix"]==1 and plan["clients"]==LANES
          and plan["rate"]==RATE and plan["seconds"]==SECONDS and plan["poll_workers"]==2
          and stats["GET"]["samples"]==v["deadlines"]["gets"]==815808
          and stats["SET"]["samples"]==144192 and stats["GET"]["p99_ns"]==v["get_p99_ns"]
          and stats["LOAD"]["completed"]==RATE*SECONDS,"different stream")
    check(verify_chains(plan,trace,stats,v["late_gets"])==v["watch"],"different exchange history")
    return row,plan,trace


def select(prefix,plan,trace):
    _,workers,_,_ = classify(plan,trace)
    starts = [[a for a,_ in gaps] for gaps in workers]
    cases = {key:[] for key in ("all","get","set","shorter","longer","unmatched")}
    for slot,ready,sent,end,*_ in trace["exchanges"]:
        cost = end-sent
        if cost<THRESHOLD:
            continue
        pos,lane = divmod(slot,len(prefix))
        worker = lane%len(workers)
        event = (slot,cost)
        cases["all"].append(event)
        get = prefix[lane][pos+1]>prefix[lane][pos]
        cases["get" if get else "set"].append(event)
        cases["shorter" if cost<FLOOR else "longer"].append(event)
        if not overlaps(starts[worker],workers[worker],ready,end):
            cases["unmatched"].append(event)
    return cases


def report():
    prefix = schedule()
    check(sum(p[-1] for p in prefix)==815808 and STEP*RATE==SECOND,"different schedule")
    base,threshold,examples = [],[],{}
    for folder,names in SERIES:
        for name in names:
            row,plan,trace = load(ROOT/"docs/results"/folder,name)
            cases = select(prefix,plan,trace)
            counts = {k:replay(prefix,events) for k,events in cases.items()}
            v = row["verified"]
            check(counts["all"][0]<=v["late_gets"] and
                  all(0<=b<=a<=counts["all"][0] and b<=counts["all"][1] for a,b in counts.values()),
                  "replay exceeds measured misses or a subset increased delays")
            clean = sum(c["ring_async_commits"] for c in row["cleaning"])
            base.append([name,row["keys"],clean,f'{v["get_p99_ns"]/1e6:.3f}',v["late_gets"],
                         len(cases["get"]),len(cases["set"])])
            for j,cut in enumerate(("250 µs","47 ms")):
                threshold.append([name,cut,*(counts[k][j] for k in cases)])
            examples[name] = cases
    table(["Run","Keys","Cleaning commits","GET p99 ms","Late GETs","Slow GET replies","Slow SET replies"],base)
    for j in range(2):
        table(["Run","Cut","All slow replies","GET only","SET only","5 to <47 ms","≥47 ms",
               "Without matching gap"],threshold[j::2])
    return examples


if __name__=="__main__":
    report()
