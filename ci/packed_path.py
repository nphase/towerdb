# SPDX-License-Identifier: BUSL-1.1
"""Join the sender and receiver of each read on the private NVMe/TCP fixture."""
from array import array
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import struct

from durable_report import check
from packed_progress import COMMAND, HEADER, FLOOR, GAP

COUNT = struct.Struct("<Q")
CALL = struct.Struct("<5Q")
PARTS = ("pending","fragments","send","between","overlap","receive","dispatch")
ARMS = ("none",*PARTS,"all")
BUDGET = 250000

POLL_HEADER = struct.Struct("<8Q")
SPAN = struct.Struct("<4Q")
POLL_CUTS = ("away","checking","both")
POLL_FIELDS = (*POLL_CUTS,"low_cpu","uncovered")


class Polls:
    """Consecutive long steps on the target's only socket poll group."""
    def __init__(self,header,spans,origin):
        first,last,calls,events,n,registered,mask,threshold = header
        check(0<first<=origin<last and calls>0 and events>0 and n==len(spans)<=524288
              and registered>=4 and mask==15 and threshold==BUDGET,"incomplete target poller")
        previous = first
        fingerprint = sha256(POLL_HEADER.pack(*header))
        for a,b,cpu,inside in spans:
            check(previous<=a<b<=last and b-a>=threshold and inside in (0,1) and cpu>=0,
                  "invalid or overlapping poll interval")
            fingerprint.update(SPAN.pack(a,b,cpu,inside))
            previous = b
        self.digest = fingerprint.hexdigest()
        self.header,self.spans = header,spans
        self.ends = [b for a,b,cpu,inside in spans]

    @classmethod
    def unpack(cls,raw,origin):
        check(len(raw)>=POLL_HEADER.size and (len(raw)-POLL_HEADER.size)%SPAN.size==0,
              "truncated poller")
        return cls(POLL_HEADER.unpack_from(raw),
                   list(SPAN.iter_unpack(raw[POLL_HEADER.size:])),origin)

    def cover(self,left,right):
        """Clip time after the last send returns and before the last readv begins."""
        if right<=left:
            return 0,0,0,0,0
        check(self.header[0]<=left<right<=self.header[1],"outside poller clock")
        i = bisect_right(self.ends,left)
        spent = [0,0]
        low = 0
        while i<len(self.spans):
            a,b,cpu,inside = self.spans[i]
            if a>=right:
                break
            overlap = min(b,right)-max(a,left)
            spent[inside] += overlap
            if cpu*10<=b-a:
                low += overlap
            i += 1
        total = sum(spent)
        return (*spent,total,low,right-left-total)



def tag(q,cid,lba,n):
    return q | cid<<6 | lba<<18 | n<<38


def split(issue,command,send,receive):
    """Split the wait at the two calls that transfer the last command byte."""
    q,cid,lba,n,entry,_ = command
    code,offset,first,a,b = send
    _,_,other,c,d = receive
    check(send[:2]==receive[:2] and code==tag(q,cid,lba,n) and offset>=72 and
          0<issue<=first<=a<=b and 0<other<=c<=d<=entry and a<=d,
          "different transport read or inverted clock")
    # Receive can run before send returns. Only assign the intersection
    # once and exclude any portion of send later than receive completion.
    sending = max(0,min(b,c)-a)
    overlap = max(0,min(b,d)-max(a,c))
    parts = (first-issue,a-first,sending,max(0,c-b),overlap,max(0,d-max(c,b)),entry-d)
    check(sum(parts)==entry-issue and min(parts)>=0,"unbalanced transport times")
    return parts


class Transport:
    """One stream per controller. All reads, including preload, must match."""
    def __init__(self,send,receive,nvme,origin,lanes,rate,poll_log=None,work=False):
        self.send,self.receive = send,receive
        self.trace = dict(send=sha256(send).hexdigest(),receive=sha256(receive).hexdigest())
        check(len(send)==len(receive),"unequal endpoint logs")
        cursor = 0
        starts,limits = [],[]
        self.counts = []
        for owner in range(4):
            count, = COUNT.unpack_from(send,cursor)
            check(0<count<=655360 and COUNT.unpack_from(receive,cursor)==(count,),"wrong controller count")
            self.counts.append(count)
            cursor += COUNT.size
            starts.append(cursor)
            cursor += count*CALL.size
            limits.append(cursor)
        check(cursor==len(send),"trailing endpoint data")
        self.offsets = array("I",[0])*HEADER.unpack_from(nvme)[1]
        last = [None]*4
        for j,pos in enumerate(range(HEADER.size,len(nvme),COMMAND.size)):
            cmd = COMMAND.unpack_from(nvme,pos)
            q,cid,lba,n,entry,done = cmd
            if q>=64:
                continue
            owner = q//16
            at = starts[owner]
            check(at<limits[owner],"missing read on transport")
            a = CALL.unpack_from(send,at)
            b = CALL.unpack_from(receive,at)
            check(a[:2]==b[:2] and a[0]==tag(q,cid,lba,n) and
                  0<a[2]<=a[3]<=a[4] and 0<b[2]<=b[3]<=b[4]<=entry and a[3]<=b[4],
                  "endpoint stream does not match target")
            if last[owner] is not None:
                prior,x,y = last[owner]
                check(q==prior and a[1]>=x[1]+72 and
                      (a[2]>=x[4] or a[2]==x[3]) and (b[2]>=y[4] or b[2]==y[3]),
                      "command bytes or calls out of order")
            last[owner] = q,a,b
            if entry>=origin:
                self.offsets[j] = at
            starts[owner] += CALL.size
        check(starts==limits,"unmatched transport reads")
        self.lanes,self.rate = lanes,rate
        self.polls = Polls.unpack(poll_log,origin) if poll_log is not None else None
        self.waits = [] if work else None
        self.arms = ARMS+POLL_CUTS if self.polls else ARMS
        self.last = [[0]*len(self.arms) for _ in range(lanes)]
        self.windows = []
        self.samples = []
        self.late = [0]*len(self.arms)
        self.tail = [0]*len(self.arms)

    def advance(self,j,client,x,command,ordinal,own,chain):
        due,_,finish,*_ = client
        cuts = [0]*len(self.arms)
        if command:
            pos = self.offsets[ordinal]
            check(pos>0,"reused or missing endpoint clocks")
            self.offsets[ordinal] = 0
            tx = CALL.unpack_from(self.send,pos)
            rx = CALL.unpack_from(self.receive,pos)
            costs = split(x[29],command,tx,rx)
            cuts[1:1+len(costs)] = costs
            total = cuts[1+len(costs)] = sum(costs)
            while len(self.windows)<=j//self.rate:
                self.windows.append(Counter())
            w = self.windows[j//self.rate]
            w["reads"] += 1
            w["tx_split"] += tx[2]!=tx[3]
            w["rx_split"] += rx[2]!=rx[3]
            w["early_rx"] += rx[4]<tx[4]
            w["send_after_submit"] += max(0,tx[2]-x[7])
            w["total"] += total
            w["long"] += total>=GAP
            if self.polls:
                cover = self.polls.cover(tx[4],rx[3])
                if self.waits is not None and cover[2]:
                    self.waits.append((j,tx[4],rx[3]))
                cuts[len(ARMS):] = cover[:3]
                for key,ns in zip(POLL_FIELDS,cover,strict=True):
                    w[key] += ns
            stamp = x[29]
            for name,ns in zip(PARTS,costs,strict=True):
                w[name] += ns
                w[name+"_late"] += ns>=BUDGET
                w[name+"_cross"] += stamp<due+BUDGET<=stamp+ns
                stamp += ns
            if own>=GAP or chain:
                self.samples.append((j,tx,rx))
        previous = self.last[j%self.lanes]
        for i,cut in enumerate(cuts):
            end = max(previous[i],due)+own-cut
            check(due<=end<=finish and (i or end==finish),"invalid serial queue replay")
            previous[i] = end
            if command:
                self.late[i] += end-due>=BUDGET
                self.tail[i] += end-due>=FLOOR

    def result(self):
        result = dict(trace=self.trace,counts=self.counts,windows=self.windows,samples=self.samples,
                      late=dict(zip(self.arms,self.late)),tail=dict(zip(self.arms,self.tail)))
        if self.polls:
            result["polls"] = [self.polls.header,self.polls.spans]
        if self.waits is not None:
            result["waits"] = self.waits
        return result


def validate(row,t):
    """Check all saved windows, poll boundaries and long GET witnesses."""
    p = t["transport"]
    check(p["trace"]==row["transport"] and set(p["trace"])=={"send","receive"} and
          all(len(bytes.fromhex(v))==32 for v in p["trace"].values()) and
          p["counts"]==t["read_counts"],"different endpoint recordings")
    polls = None
    check(("polls" in p)==("poll_group" in row),"missing target poller")
    if "polls" in p:
        polls = Polls(*p["polls"],t["origin"])
        check(polls.digest==row["poll_group"] and polls.header[1]>=t["origin"]+t["last_ns"],
              "different or truncated poll timeline")
    sums = Counter()
    for w,source in zip(p["windows"],t["windows"],strict=True):
        check(w["reads"]==source["get"] and min(w.values())>=0 and
              sum(w[k] for k in PARTS)==w["total"] and w["send_after_submit"]<=w["pending"] and
              max(w["tx_split"],w["rx_split"],w["early_rx"],w["long"])<=w["reads"] and
              all(w[k+"_late"]<=w["reads"] and w[k+"_late"]*BUDGET<=w[k] for k in PARTS),
              "unbalanced socket window")
        if polls:
            check(w["away"]+w["checking"]==w["both"] and w["low_cpu"]<=w["both"] and
                  w["both"]+w["uncovered"]==w["between"],"bad epoll partition")
        sums.update(w)
    check(sums["total"]==t["sums"]["get_to_target"] and
          sum(sums[k+"_cross"] for k in PARTS)==t["first"].get("get_to_target",0),
          "different wait total or deadline crossings")
    tail = sum(w.get("reads",0) for w in t["tails"])
    for key,observed in (("late",t["replay"]["all"]),("tail",tail)):
        r = p[key]
        check(set(r)==set(ARMS+(POLL_CUTS if polls else ())) and r["none"]==observed and
              all(0<=r["all"]<=n<=observed for n in r.values()),"impossible socket replay")
        if polls:
            check(r["between"]<=r["both"]<=min(r["checking"],r["away"]),
                  "inconsistent poll replay")
    check(p["late"]["all"]==t["replay"]["to_target"],"transport replay differs from server")
    required = {j:(x,cmd) for j,_,_,x,cmd in t["slow"] if cmd}
    for j,_,c,x,cmds in t["chain"]:
        if c[4]==1:
            check(required.setdefault(j,(x,cmds[0]))==(x,cmds[0]),"inconsistent queue evidence")
    check([s[0] for s in p["samples"]]==sorted(required),"missing endpoint witnesses")
    long = Counter()
    for j,tx,rx in p["samples"]:
        x,cmd = required[j]
        costs = split(x[29],cmd,tx,rx)
        if sum(costs)>=GAP:
            long["long"] += 1
            long["floor"] += sum(costs)>=FLOOR
            for k,ns in zip(PARTS,costs,strict=True):
                long[k] += ns
                long[k+"_slow"] += ns>=GAP
            if polls:
                cover = polls.cover(tx[4],rx[3])
                long.update(dict(zip(POLL_FIELDS,cover,strict=True)))
                long["covered"] += cover[2]>=GAP
    check(long["long"]==sums["long"] and all(long[k]<=sums[k] for k in PARTS+POLL_FIELDS),
          "different long read costs")
    return sums,long,polls
