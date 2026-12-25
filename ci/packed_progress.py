# SPDX-License-Identifier: BUSL-1.1
"""Measure progress across all four controllers while a submitted GET waits."""
from bisect import bisect_left, bisect_right
from collections import Counter
from hashlib import sha256
import gzip
import json
import struct
from itertools import pairwise

from compact_report import table
from durable_report import check

COMMAND = struct.Struct("<6Q")
HEADER = struct.Struct("<4Q")
GAP = 5000000
FLOOR = 47185920  # Lower edge of the original remote p99 histogram bucket.


def gaps(raw,t):
    """Only starts and completions of NVMe reads, writes and flushes are visible."""
    check(sha256(raw).hexdigest()==t["trace"]["nvme"],"different target recording")
    version,n,done,delay = HEADER.unpack_from(raw)
    check(version==3 and n==done and not delay and len(raw)==HEADER.size+n*COMMAND.size,
          "short target recording")
    origin = t["origin"]
    events = []
    for offset in range(HEADER.size,len(raw),COMMAND.size):
        code,_,_,_,a,b = COMMAND.unpack_from(raw,offset)
        if a>=origin:
            check(0<=code<192 and code%16 and a<=b<=origin+t["last_ns"],"unexpected target event")
            events.extend((a-origin,b-origin))
    check(len(events)==2*sum(t["target"].values()),"different target command count")
    events.sort()
    record = dict(nvme=t["trace"]["nvme"],events=len(events),
                  gaps=[[a,b] for a,b in pairwise(events) if b-a>=GAP])
    if "polls" in t.get("transport",{}):
        capture_activity(raw,record,origin,events)
        activity(t,record)
    return record


def capture_activity(raw,record,origin,events):
    """Preserve every command spanning a gap or touching either boundary."""
    spans = record["gaps"]
    edges = {origin+v for gap in spans for v in gap}
    rows = []
    pending = []
    count = 0
    for offset in range(HEADER.size,len(raw),COMMAND.size):
        cmd = COMMAND.unpack_from(raw,offset)
        a,b = cmd[4:]
        if a<origin:
            continue
        while len(pending)<len(spans) and origin+spans[len(pending)][0]<a:
            # Every start adds one. Every completion subtracts one.
            # All starts up to the boundary are known in submission order.
            n = bisect_right(events,spans[len(pending)][0])
            pending.append(2*count-n)
        count += 1
        if b-a>=GAP or a in edges or b in edges:
            rows.append(cmd)
    while len(pending)<len(spans):
        n = bisect_right(events,spans[len(pending)][0])
        pending.append(2*count-n)
    record.update(commands=rows,pending=pending,checksum=checksum(rows))


def checksum(rows):
    return sha256(b"".join(COMMAND.pack(*row) for row in rows)).hexdigest()


def activity(t,record):
    """A pending command is between target execution entry and completion entry."""
    spans = record["gaps"]
    origin = t["origin"]
    rows = list(map(tuple,record["commands"]))
    edges = {origin+v for gap in spans for v in gap}
    check(len(record["pending"])==len(spans) and
          record["nvme"]==t["trace"]["nvme"] and record["events"]==2*sum(t["target"].values()),
          "wrong target activity log")
    marks = set()
    previous = origin
    last = {}
    for code,cid,lba,n,a,b in rows:
        q = code%64
        check(0<=code<192 and q%16 and 0<=cid<4096 and 0<=lba<1<<64 and
              (1<=n<=32 if code<128 else lba==n==0) and
              previous<=a<=b<=origin+t["last_ns"] and last.get((q,cid),0)<=a and
              (a in edges or b in edges or b-a>=GAP),"bad target boundary command")
        marks.update((a,b))
        previous = a
        last[q,cid] = b
    check(edges<=marks and checksum(rows)==record["checksum"],"missing or changed target gap boundary")
    known = {tuple(cmd) for *_,cmd in t["slow"] if cmd}
    known.update(tuple(cmd) for *_,group in t["chain"] for cmd in group)
    witnesses = set(rows)
    check(all(cmd in witnesses for cmd in known if cmd[4] in edges or cmd[5] in edges or cmd[5]-cmd[4]>=GAP),
          "missing matched target command")

    summary = {name:Counter() for name in ("None","Reads","Writes or flushes","Both")}
    hits,free,other = set(),set(),set()
    longest = None
    end = 0
    for (x,y),count in zip(spans,record["pending"],strict=True):
        a,b = origin+x,origin+y
        check(end<=x<=y-GAP and not any(a<v<b for v in marks),"event inside target gap")
        end = y
        active = [r for r in rows if r[4]<=a and b<=r[5]]
        check(len(active)==count,"wrong number of outstanding target commands")
        owners = {code%64//16 for code,*_ in active}
        ops = Counter(r[0]//64 for r in active)
        if ops[0]:
            kind = "Reads" if ops[0]==count else "Both"
        else:
            kind = "Writes or flushes" if count else "None"
        starts = any(r[4]==b for r in rows)
        finishes = any(r[5]==b for r in rows)
        s = summary[kind]
        s["gaps"] += 1
        s["duration"] += b-a
        s["start"] += starts and not finishes
        s["complete"] += finishes and not starts
        s["tied"] += starts and finishes
        if longest is None or b-a>longest[0]:
            longest = (b-a,ops[0],ops[1],ops[2],len(owners))
        for slot,tx,rx in t["transport"]["samples"]:
            if min(b,rx[3])-max(a,tx[4])<GAP:
                continue
            s["pairs"] += 1
            hits.add(slot)
            if (tx[0]&63)//16 not in owners:
                s["free"] += 1
                free.add(slot)
                if owners:
                    other.add(slot)
    return summary,(len(hits),len(free),len(other)),longest


def save(path,record):
    with path.open("x") as f:
        json.dump(record,f,separators=(",",":"))
        f.write("\n")


def analyze(t,record,observer):
    check(record["nvme"]==t["trace"]["nvme"] and record["events"]==2*sum(t["target"].values()),
          "different target log")
    gaps = record["gaps"]
    prev = 0
    for a,b in gaps:
        check(prev<=a and a+GAP<=b<=t["last_ns"],"bad gap bounds")
        prev = b
    touched = set()
    summary = Counter()
    for _,_,_,x,cmd in t["slow"]:
        if not cmd:
            continue
        issue,submitted = x[29],x[7]
        start,end = cmd[4:]
        for tick in (start,end):
            at = tick-t["origin"]
            index = bisect_left(gaps,at,key=lambda g:g[1])
            check(index==len(gaps) or not gaps[index][0]<at<gaps[index][1],"event inside target gap")
        if start-issue<GAP:
            continue
        summary["slow"] += 1
        summary["total"] += start-issue
        summary["post"] += max(0,start-submitted)
        summary["before"] += min(start,submitted)-issue>=GAP
        summary["floor"] += start-issue>=FLOOR
        if start-submitted<GAP:
            continue
        summary["after"] += 1
        left,right = submitted-t["origin"],start-t["origin"]
        empty = hit = joint = False
        i = bisect_left(gaps,left,key=lambda g:g[1])
        while i<len(gaps) and gaps[i][0]<right:
            a,b = gaps[i]
            u,v = max(a,left),min(b,right)
            if v-u>=GAP:
                touched.add(i)
                hit = True
                empty |= u==left and v==right
                joint |= any(min(v,y)-max(u,z)>=GAP for z,y in observer)
            i += 1
        summary["empty"] += empty
        summary["gap"] += hit
        summary["joint"] += joint
        summary["floor_gap"] += hit and start-issue>=FLOOR
    summary["distinct"] = len(touched)
    summary["count"] = len(gaps)
    summary["time"] = sum(b-a for a,b in gaps)
    return summary


def compare(runs,folder):
    rows = []
    states,requests = [],[]
    for name,(_,t,*_) in runs.items():
        with gzip.open(folder/(name+".txt.gz"),"rt") as f:
            w = json.loads(next(l[6:] for l in f if l.startswith("WATCH ")))
        check(w["threshold_ns"]==GAP and w["observer"]["first"]<=0 and
              w["observer"]["last"]>=t["last_ns"],"observer coverage changed")
        record = json.loads((folder/(name+".gaps.json")).read_text())
        s = analyze(t,record,w["observer"]["gaps"])
        if "polls" in t.get("transport",{}):
            groups,counts,longest = activity(t,record)
            for kind,g in groups.items():
                states.append([name,kind,g["gaps"],f'{g["duration"]/1e6:,.3f}',
                               g["start"],g["complete"],g["tied"],g["pairs"],g["free"]])
            peak = [f'{longest[0]/1e6:,.3f}',*longest[1:]] if longest else ["—"]*5
            requests.append([name,*counts,*peak])
        share = f'{s["post"]*100/s["total"]:.3f}%' if s["total"] else "—"
        rows.append([name,s["slow"],s["before"],s["after"],share,s["empty"],s["gap"],s["joint"],
                     s["floor"],s["floor_gap"],s["distinct"],s["count"],f'{s["time"]/1e6:.3f}'])
    table(["Run","To target","Before","After","Time after","Whole","Part or whole",
           "Joint","≥47.186 ms","Of those with a gap","Touched","All gaps","Gap ms"],rows)
    if states:
        table(["Run","Outstanding","Gaps","ms","Next start","Next completion","Tied",
               "GET pairs","No local command"],states)
        table(["Run","GETs","No local command","Other only","Longest gap ms",
               "Reads","Writes","Flushes","Controllers"],requests)
