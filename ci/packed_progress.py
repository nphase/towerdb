# SPDX-License-Identifier: BUSL-1.1
"""Measure progress across all four controllers while a submitted GET waits."""
from bisect import bisect_left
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
    return dict(nvme=t["trace"]["nvme"],events=len(events),
                gaps=[[a,b] for a,b in pairwise(events) if b-a>=GAP])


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
    for name,(_,t,*_) in runs.items():
        with gzip.open(folder/(name+".txt.gz"),"rt") as f:
            w = json.loads(next(l[6:] for l in f if l.startswith("WATCH ")))
        check(w["threshold_ns"]==GAP and w["observer"]["first"]<=0 and
              w["observer"]["last"]>=t["last_ns"],"observer coverage changed")
        record = json.loads((folder/(name+".gaps.json")).read_text())
        s = analyze(t,record,w["observer"]["gaps"])
        share = f'{s["post"]*100/s["total"]:.3f}%' if s["total"] else "—"
        rows.append([name,s["slow"],s["before"],s["after"],share,s["empty"],s["gap"],s["joint"],
                     s["floor"],s["floor_gap"],s["distinct"],s["count"],f'{s["time"]/1e6:.3f}'])
    table(["Run","To target","Before","After","Time after","Whole","Part or whole",
           "Joint","≥47.186 ms","Of those with a gap","Touched","All gaps","Gap ms"],rows)
