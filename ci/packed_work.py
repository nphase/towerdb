# SPDX-License-Identifier: BUSL-1.1
"""Attribute wall time in long SPDK poll steps to the innermost timed call."""
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import struct

from durable_report import check
from packed_path import BUDGET, Polls
from packed_progress import COMMAND, FLOOR, GAP, HEADER as TARGET_HEADER
import host_progress


HEADER = struct.Struct("<8Q")
AIO_HEADER = struct.Struct("<11Q")
CHANGE = struct.Struct("<3Q")
KINDS = ("other","submit","complete","send","readv","io_read","io_write","fsync","poll")
POLL = len(KINDS)-1


def timeline(header,changes,polls,expected):
    """The log represents transitions, not inclusive call durations."""
    version,steps,n,unused,issued,done,sends,reads,*io = header
    check((version==1 and not io or version==2 and len(io)==3 and min(io)>0 and sum(io)==issued)
          and steps==len(polls.spans) and 0<=n==len(changes)<=1<<20 and not unused
          and issued==done and min(issued,sends,reads)>0,"incomplete target work counts")
    digest = sha256((HEADER if version==1 else AIO_HEADER).pack(*header))
    pieces = []
    cursor = 0
    for i,(left,right,cpu,inside) in enumerate(polls.spans):
        at = left
        current = POLL if inside else 0
        while cursor<n and changes[cursor][0]==i:
            step,stamp,kind = changes[cursor]
            check(not inside and at<=stamp<=right and 0<=kind<POLL and (current or kind)
                  and (kind<5 or (version==2 and current==1)) and (current<5 or kind==1),
                  "transition outside target step")
            digest.update(CHANGE.pack(step,stamp,kind))
            if stamp>at:
                pieces.append((at,stamp,current,i))
            at,current = stamp,kind
            cursor += 1
        check(inside or not current,"unterminated target call")
        if at<right:
            pieces.append((at,right,current,i))
    check(cursor==n and digest.hexdigest()==expected,"wrong target work trace")
    return pieces


def clipped(pieces,origin,end):
    for a,b,k,i in pieces:
        left,right = max(a,origin),min(b,end)
        if left<right:
            yield left,right,k,i


def long_intervals(pieces,origin):
    return [(a-origin,b-origin) for a,b,_,_ in pieces if b-a>=GAP]


def check_calls(pieces,nvme):
    """Match every retained Linux I/O call to its enclosing target command."""
    offsets = range(TARGET_HEADER.size,len(nvme),COMMAND.size)
    previous = -1
    for a,b,k,_ in pieces:
        if k not in (5,6,7):
            continue
        i = bisect_right(offsets,a,key=lambda off:COMMAND.unpack_from(nvme,off)[4])-1
        check(i>previous,"missing or reused target request")
        code,_,_,_,start,finish = COMMAND.unpack_from(nvme,offsets[i])
        check(code//64==k-5 and start<=a<b<=finish and
              (i+1==len(offsets) or COMMAND.unpack_from(nvme,offsets[i+1])[4]>=b),
              "Linux call outside its NVMe command")
        previous = i


def collect(row,t,raw,host,nvme):
    layout = AIO_HEADER if raw[:8]==struct.pack("<Q",2) else HEADER
    check(len(raw)>=layout.size and (len(raw)-layout.size)%CHANGE.size==0,"short target work log")
    header = layout.unpack_from(raw)
    check(header[4]==TARGET_HEADER.unpack_from(nvme)[1],"target command count differs")
    changes = list(CHANGE.iter_unpack(raw[layout.size:]))
    start = t["origin"]
    polls = Polls(*t["transport"]["polls"],start)
    pieces = timeline(header,changes,polls,row["target_work"])
    check_calls(pieces,nvme)
    spans = clipped(pieces,start,start+t["last_ns"])
    windows = long_intervals(spans,start)
    witness = host_progress.join_intervals(windows,start,host,row["target_work"],0,t["last_ns"])
    return dict(header=header,changes=changes,host=witness)


def intersect(pieces,waits,origin,end,windows,cuts=None):
    """Intersect each socket wait with disjoint activity. Several GETs can overlap."""
    ends = [b for _,b,_,_ in pieces]
    totals = Counter()
    observed = [Counter() for _ in windows]
    previous = -1
    for slot,left,right in waits:
        check(previous<slot<16000*len(windows) and origin+slot*62500<=left<right<=end,
              "invalid GET wait")
        previous = slot
        by_kind = Counter()
        idx = bisect_right(ends,left)
        check(idx<len(pieces) and pieces[idx][0]<right,"no long poll overlap")
        while idx<len(pieces) and pieces[idx][0]<right:
            a,b,k,i = pieces[idx]
            ns = min(b,right)-max(a,left)
            by_kind[KINDS[k]] += ns
            observed[slot//16000]["checking" if k==POLL else "away"] += ns
            idx += 1
        totals.update(by_kind)
        if cuts is not None:
            cuts[slot] = by_kind
    for w,actual in zip(windows,observed,strict=True):
        check(all(w[k]==actual[k] for k in ("checking","away")),"missing or inconsistent GET wait")
    return totals


def arms(version):
    return ("none","submission","send","other","poll","both")+(
        ("io_read","io_write","fsync","submit") if version==2 else ())


def replay(t,clients,row):
    """Shorten only the GET wait between socket calls. Leave SET service intact."""
    p = t["transport"]
    start = t["origin"]
    polls = Polls(*p["polls"],start)
    w = t["work"]
    pieces = timeline(w["header"],w["changes"],polls,row["target_work"])
    cuts = {}
    intersect(pieces,p["waits"],start,start+t["last_ns"],p["windows"],cuts)
    names = arms(w["header"][0])
    late,tail = [0]*len(names),[0]*len(names)
    last = [[0]*len(names) for _ in range(16)]
    zeros = [0]*len(names)
    for j,(due,_,finish,_,op,_) in enumerate(clients):
        prior = last[j%16]
        own = finish-max(due,prior[0])
        savings = zeros
        if j in cuts:
            parts = cuts.pop(j)
            check(op==1 and 0<sum(parts.values())<=own,"wait outside a GET")
            parts["both"] = sum(parts.values())
            parts["submission"] = sum(parts[k] for k in ("submit","io_read","io_write","fsync"))
            savings = [parts[k] for k in names]
        for i,cut in enumerate(savings):
            end = max(due,prior[i])+own-cut
            prior[i] = end
            if op==1:
                late[i] += end-due>=BUDGET
                tail[i] += end-due>=FLOOR
        check(prior[0]==finish and due==start+j*62500,"wrong client schedule")
    check(not cuts,"missing GET at end of replay")
    return dict(late=dict(zip(names,late)),tail=dict(zip(names,tail)))


def observer_intersections(left,right,observer,event):
    """Bracket only the subinterval where the independent guest observer was quiet."""
    for x,y in observer:
        a,b = max(x,left),min(y,right)
        if b-a>=GAP:
            yield host_progress.measure(a,b,event["samples"],event["ticks"])


def details(row,t,observer=(),commands=None):
    p = t["transport"]
    start,end = t["origin"],t["origin"]+t["last_ns"]
    polls = Polls(*p["polls"],start)
    check(polls.digest==row["poll_group"] and polls.header[1]>=end,"wrong target poll trace")
    work = t["work"]
    pieces = list(clipped(timeline(work["header"],work["changes"],polls,row["target_work"]),start,end))
    calls = t["target_calls"]
    check(len(calls)==3 and sum(calls)==work["header"][4] and calls[0]==sum(t["read_counts"])
          and calls[1]>=t["target"]["writes"] and calls[2]>=t["target"]["flushes"],
          "different command counts")
    if work["header"][0]==2:
        check(list(work["header"][8:])==calls,"different AIO traffic")
    waits = intersect(pieces,p["waits"],start,end,p["windows"])
    version = work["header"][0]
    for field in ("late","tail"):
        counts = work["replay"][field]
        check(set(counts)==set(arms(version)) and counts["poll"]==p[field]["checking"]
              and all(counts[k]==p[field][k] for k in ("none","both"))
              and all(counts["both"]<=n<=counts["none"] for n in counts.values()),
              "wrong target work replay")
        if version==2:
            check(all(counts["submission"]<=counts[k] for k in ("submit","io_read","io_write","fsync")),
                  "submission stage eliminated too few waits")
    matched = {j:(a,b) for j,a,b in p["waits"]}
    for slot,tx,rx in p["samples"]:
        expected = (tx[4],rx[3]) if polls.cover(tx[4],rx[3])[2] else None
        check(matched.get(slot)==expected,"different wait in socket trace")

    wall,slow = Counter(),Counter()
    host = work["host"]
    host_progress.verify_intervals(long_intervals(pieces,start),host,row["target_work"])
    events = iter(host["events"])
    get_keys = {tuple(cmd):c[3] for _,_,c,_,cmd in t["slow"] if cmd}
    longest = None
    for a,b,k,i in pieces:
        ns = b-a
        name = KINDS[k]
        wall[name] += ns
        if k in (5,6,7):
            slow["retained"] += 1
        if ns<GAP:
            continue
        if commands is not None and k in (5,6,7):
            # A command covering the whole call also lasts at least GAP.
            # All such commands are in the progress witnesses, in start order.
            hit = next((cmd for cmd in reversed(commands) if cmd[4]<=a and b<=cmd[5]),None)
            check(hit is not None and hit[0]//64==k-5,"missing long Linux call witness")
            if k==5:
                from stream_check import version_width
                key = get_keys.get(tuple(hit))
                slow[version_width(key) if key is not None else "probe"] += 1
        event = next(events)
        e = event["stats"]
        upper = polls.spans[i][2]
        slow[name] += 1
        slow["count"] += 1
        slow["duration"] += ns
        slow["low"] += 10*upper<=ns
        slow["guest"] += e["guest"]>0
        slow["host"] += e["host"]>0
        slow["host_only"] += e["host"]>0 and e["guest"]==0
        slow["host_ns"] += e["host_span_ns"]
        shared = list(observer_intersections(a-start,b-start,observer,event))
        visible = [s for s in shared if not s["guest"] and s["host"]]
        slow["shared"] += bool(shared)
        slow["confirmed"] += bool(visible)
        slow["confirmed_reads"] += bool(visible) and name=="io_read"
        slow["certain_ns"] += sum(s["host_span_ns"] for s in visible)
        if longest is None or ns>longest[1]:
            longest = (name,ns,upper,e["guest"],e["host"],e["host_span_ns"])
    away,inside,total,*_ = polls.cover(start,end)
    check(wall["poll"]==inside and sum(wall.values())==total,"lost part of target step")
    return wall,waits,slow,longest
