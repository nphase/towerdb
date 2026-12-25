# SPDX-License-Identifier: BUSL-1.1
"""Join a local packed capacity run by socket sequence, controller and NVMe command."""
import argparse
from array import array
from bisect import bisect_left
from collections import Counter, defaultdict
from contextlib import ExitStack
from hashlib import sha256
import gzip
import json
import mmap
from pathlib import Path
import struct
import sys

from cache_schedule import generator
from compact_report import shard, table
from desktop_path import ROOT
from durable_report import check
from packed_capacity import PAGE, schedule, plan, audit
import packed_progress
import packed_path
from packed_progress import COMMAND, HEADER, GAP, FLOOR
from pcie_trace import durations
from stream_check import fields, version_width

CLIENT = struct.Struct("<6Q")
SERVER = struct.Struct("<33Q")
LANES, RATE, TICK, BUDGET = 16,16000,62500,250000
ARCHIVE = ROOT/"docs/results/packed-timing"


class Target:
    """Use offsets into a mapping instead of keeping millions of Python tuples."""
    def __init__(self,raw,origin,pages):
        version,count,done,delay = HEADER.unpack_from(raw)
        check(version==3 and 0<count==done<=1<<22 and not delay and
              len(raw)==HEADER.size+count*COMMAND.size,"wrong target trace")
        self.raw = raw
        self.reads = defaultdict(lambda:array("I"))
        self.commits = [array("I") for _ in range(4)]
        self.seen = bytearray(count)
        self.read_counts = [0]*4
        self.read_pages = [0]*4
        self.write_pages = [0]*4
        self.ops = Counter()
        self.calls = [0]*3
        previous = 0
        last = {}
        for offset in range(HEADER.size,len(raw),COMMAND.size):
            code,cid,lba,n,a,b = COMMAND.unpack_from(raw,offset)
            op,q = divmod(code,64)
            owner,qid = divmod(q,16)
            check(0<=op<=2 and qid and cid<4096 and 0<a<=b and previous<=a and
                  last.get((q,cid),0)<=a and (0<n<=32 and lba+n<=pages if op<2 else n==lba==0),
                  "invalid command, queue or clock order")
            previous = a
            last[q,cid] = b
            self.calls[op] += 1
            if op==0:
                self.read_counts[owner] += 1
                self.read_pages[owner] += n
            if op==1:
                self.write_pages[owner] += n
            if a<origin:
                check(b<=origin,"preload still running")
                continue
            self.ops[("reads","writes","flushes")[op]] += 1
            if op==0:
                self.reads[q,cid].append(offset)
            else:
                self.commits[owner].append(offset)
        self.positions = [0]*4
        self.descriptors = [None]*4
        self.pages = pages
        self.next_page = [None]*4
        self.last_ready = [0]*4

    def read(self,x):
        q,cid,lba,n,issue,callback,poll,checks = x[25:]
        check(0<q<16 and cid<4096 and 1<=n<=3 and checks and
              x[6]<=issue<=x[7]<=callback<=x[8]<=x[11] and issue<=poll<=callback,"bad async read")
        entries = self.reads.get((16*x[4]+q,cid),())
        i = bisect_left(entries,issue,key=lambda p:COMMAND.unpack_from(self.raw,p)[4])
        check(i<len(entries),"unmatched queue command")
        offset = entries[i]
        row = COMMAND.unpack_from(self.raw,offset)
        j = (offset-HEADER.size)//COMMAND.size
        check(not self.seen[j] and row[2:4]==(lba,n) and issue<=row[4]<=row[5]<=callback and
              (i+1==len(entries) or COMMAND.unpack_from(self.raw,entries[i+1])[4]>=callback),
              "mismatched or reused GET")
        self.seen[j] = 1
        self.ordinal = j
        return row

    def publication(self,owner,issued,bounds):
        """Only one publication runs per owner. Several SETs can share it."""
        data,barrier,descriptor,ready = bounds
        entries = self.commits[owner]
        cursor = self.positions[owner]
        commands = []
        last = self.last_ready[owner]
        while len(commands)<12:
            check(cursor<len(entries),"incomplete commit")
            row = COMMAND.unpack_from(self.raw,entries[cursor])
            code,cid,lba,n,a,b = row
            op = code//64
            check(last<=a,"overlapping publication commands")
            last = b
            commands.append(row)
            cursor += 1
            if len(commands)>1 and commands[-2][0]//64==2:
                check(op==1 and n==1 and barrier>=commands[-2][5] and b<=descriptor and
                      self.pages-512<=lba<self.pages,"bad descriptor")
                prev = self.descriptors[owner]
                check(prev is None or (lba-prev)%512==1,"bad descriptor rotation")
                self.descriptors[owner] = lba
            elif op==2:
                if len(commands)>=4 and commands[-3][0]//64==2:
                    check(b<=ready,"late final flush")
                    break
                check(len(commands)>=2 and b<=barrier,"bad first flush")
            else:
                check(op==1 and issued<=a and b<=data and 2<=lba and lba+n<=self.pages-512 and
                      self.next_page[owner] in (None,lba),"data write outside commit")
                self.next_page[owner] = lba+n
        else:
            raise ValueError("missing final flush")
        check(len(commands)>=4 and commands[-3][0]//64==commands[-1][0]//64==2 and
              commands[-2][0]//64==1,"missing durable publication")
        self.positions[owner] = cursor
        self.last_ready[owner] = ready
        return commands


def server_index(raw,count):
    check(len(raw)==count*SERVER.size,"wrong server trace size")
    offsets = array("i",[-1])*count
    writes = [defaultdict(list) for _ in range(4)]
    for i,x in enumerate(SERVER.iter_unpack(raw)):
        slot = x[1]*LANES+x[0]-1
        check(1<=x[0]<=LANES and slot<count and offsets[slot]==-1 and x[24]==1
              and 0<=x[3]<4 and 0<=x[4]<4 and x[2] in (1,2),"duplicate or incomplete exchange")
        offsets[slot] = i*SERVER.size
        if x[2]==2:
            writes[x[4]][x[8:12]].append(slot)
    return offsets,writes


def publications(target,raw,offsets,writes,chain):
    costs = array("Q",[0])*len(offsets)
    result = []
    for owner,groups in enumerate(writes):
        sets = 0
        total = [0]*4
        for bounds,slots in sorted(groups.items()):
            check(1<=len(slots)<=8,"invalid write group")
            samples = [SERVER.unpack_from(raw,offsets[s]) for s in slots]
            issued = max(x[6] for x in samples)
            rows = target.publication(owner,issued,bounds)
            ns = [b-a for _,_,_,_,a,b in rows]
            totals = [sum(ns[:-3]),*ns[-3:]]
            total = [a+b for a,b in zip(total,totals)]
            for slot in slots:
                costs[slot] = sum(ns)
                if slot in chain:
                    chain[slot] = rows
            sets += len(slots)
        check(target.positions[owner]==len(target.commits[owner]),"unmatched commit commands")
        result.append(dict(sets=sets,groups=len(groups),target_ns=total,end_page=target.next_page[owner]))
    return costs,result


GET = ("dispatch","admission","forward","queue","plan","to_target","target","to_callback","consume","return","reply")
SET = ("dispatch","admission","forward","queue","stage","data","first_flush","descriptor","final_flush","return","reply")
ARMS = ("all","admission","forward","queue","to_target","target","to_callback","get_io",
        "delivery","publication","set","storage","no_slow","no_service")


def stages(client,x,previous,command):
    due,sent,finish,key,op,owner = client
    free = max(due,previous)
    check(due>0 and free<=sent<=x[5] and (x[18] or x[11])<=finish and
          x[2]==op and x[4]==owner and x[24]==1 and not x[22],"invalid causal order or operation")
    durations(x[:19])
    # The server's write return may be later than client verification.
    # End the path at the verified client result in every case.
    marks = [free,sent,x[5],x[16] or x[5],x[6]]
    if op==1:
        q,cid,lba,n,issue,callback,poll,checks = x[25:]
        check(x[23]==2 and x[6]<=x[19]<=x[20]<=issue<=x[7]<=callback and x[21] and command and
              0<q<16 and cid<4096 and 1<=n<=3 and
              command[:4]==(owner*16+q,cid,lba,n) and issue<=command[4]<=command[5]<=callback and
              issue<=poll<=callback and checks and callback<=x[8]<=x[11],"invalid target match")
        marks.extend([issue,command[4],command[5],callback,x[11]])
    else:
        # A fallback through the general command executor samples wall
        # time even for SET without PX. No expiry decision is allowed.
        sampled = x[6]<=x[19]<=x[20]<=x[7] and x[21]>0
        check(op==2 and (not any(x[19:22]) or sampled) and not x[23] and
              not any(x[25:]) and not command,"bad SET tag")
        marks.extend(x[7:12])
    marks.extend([x[18] or x[11],finish])
    costs = [b-a for a,b in zip(marks,marks[1:])]
    check(min(costs)>=0 and sum(costs)==finish-free,"request cost mismatch")
    return free,costs


def savings(get,costs,svc):
    _,admit,forward,queue,_,send,target,callback,_,back,reply = costs
    io = send+target+callback if get else 0
    publish = 0 if get else sum(costs[5:9])
    return (0,admit,forward,queue,send if get else 0,target if get else 0,callback if get else 0,io,
            back+reply,publish,0 if get else svc,io+publish,max(svc-GAP,0),svc)


def link(folder,seconds,transport=False,poll_group=False,work=False):
    """Input is from a single offline VM. Validate all joins before saving."""
    count = RATE*seconds
    with ExitStack() as stack:
        def mapped(name):
            f = stack.enter_context((folder/name).open("rb"))
            return stack.enter_context(mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ))
        client,server,nvme,owner = map(mapped,("client","server","nvme","owners"))
        check(len(client)==count*CLIENT.size and seconds in (5,60),"invalid client count")
        origin = CLIENT.unpack_from(client)[0]
        target = Target(nvme,origin,12288 if seconds==5 else 300032)
        offsets,writes = server_index(server,count)
        start = [0]*LANES
        last = [0]*LANES
        worst = (-1,0,0)
        for j,(due,_,finish,_,op,_) in enumerate(CLIENT.iter_unpack(client)):
            lane = j%LANES
            if last[lane]<=due:
                start[lane] = j
            if op==1 and finish-due>worst[0]:
                worst = finish-due,start[lane],j
            last[lane] = finish
        chain = dict.fromkeys(range(worst[1],worst[2]+1,LANES))
        totals,by_owner = publications(target,server,offsets,writes,chain)
        print("Verified publications",sum(o["groups"] for o in by_owner),flush=True,file=sys.stderr)
        path = None
        if transport:
            path = packed_path.Transport(mapped("send"),mapped("receive"),nvme,origin,LANES,RATE,
                                         mapped("epoll") if poll_group else None,work)
        result = analyze(client,server,offsets,target,totals,origin,count,chain,path)
        if path:
            result["transport"] = path.result()
            if work:
                result["target_calls"] = target.calls
        result["chain"] = list(chain.values())
        from step_report import owners
        phases,delays = owners(owner,origin,origin+result["last_ns"])
        result.update(target=dict(target.ops),by_owner=by_owner,read_counts=target.read_counts,
                      read_pages=target.read_pages,write_pages=target.write_pages,
                      phase_counts=[len(a) for a in phases],slow_reads=[len(a) for a in delays],
                      trace={name:sha256(raw).hexdigest() for name,raw in
                             zip(("client","server","nvme","owners"),(client,server,nvme,owner))})
        return result


def analyze(client,server,offsets,target,totals,origin,count,chain,path=None):
    keys = 65536 if count==80000 else 4194304
    rng = [generator(42+i) for i in range(LANES)]
    last = [0]*LANES
    earlier = [[0]*len(ARMS) for _ in range(LANES)]
    windows = [Counter() for _ in range(count//RATE)]
    slow = []
    first = Counter()
    alone = Counter()
    sums = Counter()
    maxima = Counter()
    late_own = Counter()
    late = [0]*len(ARMS)
    op_counts = Counter()
    tail = bytes(range(248))
    for j,c in enumerate(CLIENT.iter_unpack(client)):
        due,sent,finish,k,op,owner = c
        lane = j%LANES
        draw = rng[lane]
        check(due==origin+j*TICK and k==draw(32)%(keys//LANES)*LANES+lane and
              op==1+int(draw(32)%100>=85) and owner==shard(k.to_bytes(8,"little")+tail,4),
              "unexpected schedule, key or route")
        x = SERVER.unpack_from(server,offsets[j])
        get = op==1
        cmd = target.read(x) if get else ()
        free,costs = stages(c,x,last[lane],cmd)
        own = finish-free
        if path:
            path.advance(j,c,x,cmd,target.ordinal if get else None,own,j in chain)
        labels = GET if get else SET
        label = "get" if get else "set"
        op_counts[label] += 1
        w = windows[j//RATE]
        w[label] += 1
        w[label+"_ns"] += finish-due
        w[label+"_max"] = max(w[label+"_max"],finish-due)
        w[label+"_own_max"] = max(w[label+"_own_max"],own)
        if own>=GAP:
            slow.append((j,last[lane],c,x,cmd))
            w[label+"_slow"] += 1
        if j in chain:
            chain[j] = (j,last[lane],c,x,[cmd] if get else chain[j])
        last[lane] = finish
        if get:
            w["late"] += finish-due>=BUDGET
            w["own_late"] += own>=BUDGET
            w["blocked_ns"] += free-due
            w["other_ns"] += sent-free
            w["rtt_ns"] += finish-sent
            w["checks"] += x[32]
            w["poll_before_completion"] += x[31]<cmd[5]
        else:
            w["commit_target_ns"] += totals[j]
        at = free
        if free-due>=BUDGET:
            first[label+"_prior"] += 1
        for name,ns in zip(labels,costs,strict=True):
            tag = label+"_"+name
            if at<due+BUDGET<=at+ns:
                first[tag] += 1
            if at<free+BUDGET<=at+ns:
                late_own[tag] += 1
            at += ns
            if ns>=BUDGET:
                alone[tag] += 1
            sums[tag] += ns
            if ns>maxima[tag]:
                maxima[tag] = ns
        # Advance each lane from its own recomputed finish. Never sum the
        # original waiting time with a newly shortened previous request.
        prev = earlier[lane]
        for arm,cut in enumerate(savings(get,costs,own)):
            end = max(prev[arm],due)+own-cut
            check(due<=end<=finish and (arm or end==finish),"invalid replay")
            prev[arm] = end
            if get and end-due>=BUDGET:
                late[arm] += 1
    check(sum(target.seen)==op_counts["get"],"missed async reads")
    return dict(commands=dict(op_counts),windows=windows,slow=slow,first=first,alone=alone,
                late_own=late_own,sums=sums,maxima=maxima,origin=origin,last_ns=max(last)-origin,
                replay=dict(zip(ARMS,late)))


def percentile(sorted_ns,denominator):
    """Return the same capped bin ceiling as the client for the specified tail."""
    ns = sorted_ns[-1-len(sorted_ns)//denominator]
    return min(sorted_ns[-1],ns|((1<<max(0,ns.bit_length()-10))-1))


def check_histograms(raw,v):
    by_size = {128:[],512:[],8192:[]}
    rtt,sets = [],[]
    for due,sent,finish,k,op,_ in CLIENT.iter_unpack(raw):
        if op==1:
            by_size[version_width(k)].append(finish-due)
            rtt.append(finish-sent)
        else:
            sets.append(finish-due)
    for size,values in by_size.items():
        values.sort()
        h = v["widths"][str(size)]
        check(len(values)==h["gets"] and sum(ns>=BUDGET for ns in values)==h["late"] and
              (percentile(values,100),percentile(values,1000),values[-1])==
              (h["p99_ns"],h["p999_ns"],h["max_ns"]),"different latency by size")
    gets = sorted(ns for values in by_size.values() for ns in values)
    check(percentile(gets,100)==v["get_p99_ns"] and percentile(gets,1000)==v["get_p999_ns"] and
          percentile(sorted(rtt),100)==v["timing"]["rtt_p99_ns"] and
          percentile(sorted(sets),100)==v["deadlines"]["set_p99_ns"],"different client histogram")


def tails(raw,origin):
    """Start a new queue whenever the prior reply is ready by the next arrival."""
    windows = [Counter() for _ in range(len(raw)//(RATE*CLIENT.size))]
    prior = [0]*LANES
    largest = [0]*LANES
    crossed = [False]*LANES
    for j,(due,sent,finish,k,op,owner) in enumerate(CLIENT.iter_unpack(raw)):
        lane = j%LANES
        free = max(due,prior[lane])
        check(due==origin+j*TICK and free<=sent<=finish,"invalid client clocks")
        if free==due:
            largest[lane] = 0
            crossed[lane] = False
        prior[lane] = finish
        largest[lane] = max(largest[lane],finish-free)
        if op==1 and finish-due>=FLOOR:
            w = windows[j//RATE]
            w["reads"] += 1
            w["prior"] += free-due>=FLOOR
            w["own"] += finish-free>=FLOOR
            w["combined"] += max(free-due,finish-free)<FLOOR
            w["both"] += min(free-due,finish-free)>=FLOOR
            if not crossed[lane]:
                w["queues"] += 1
                w["shorter"] += largest[lane]<FLOOR
                crossed[lane] = True
    return windows


def overlaps(folder,t):
    """Partition owner wait into disjoint intersections, merging shared SET groups."""
    from read_timing import Coverage, split_wait
    from step_report import owners
    with (folder/"server").open("rb") as f,mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ) as rows:
        raw = (folder/"owners").read_bytes()
        check(sha256(rows).hexdigest()==t["trace"]["server"] and sha256(raw).hexdigest()==t["trace"]["owners"],
              "different owner clocks")
        phases,_ = owners(raw,t["origin"],t["origin"]+t["last_ns"])
        spans = [[] for _ in range(4)]
        for x in SERVER.iter_unpack(rows):
            if x[2]==2:
                spans[x[4]].append((x[7],x[11]))
        commits = [Coverage(s) for s in spans]
        long = [Coverage((a,b) for a,b,_,_ in group) for group in phases]
        low = [Coverage((a,b) for a,b,cpu,_ in group if 10*cpu<=b-a) for group in phases]
        chain = {s for s,*_ in t["chain"]}
        totals = {k:[0]*5 for k in ("get","set","chain_get","chain_set")}
        for x in SERVER.iter_unpack(rows):
            i = x[4]
            start,end = x[16] or x[5],x[6]
            parts = split_wait(start,end,commits[i],long[i])
            low_ns = sum(b-a for a,b in low[i].within(start,end))
            check(sum(parts)==end-start and min(parts)>=0 and low_ns<=parts[1]+parts[2],"bad owner overlap")
            key = "get" if x[2]==1 else "set"
            for k in (key,"chain_"+key) if x[1]*LANES+x[0]-1 in chain else (key,):
                for j,ns in enumerate((*parts,low_ns)):
                    totals[k][j] += ns
    return totals


def check_witness(item,t,keys):
    j,previous,c,x,records = item
    due,sent,finish,k,op,owner = c
    check(0<=j<sum(t["commands"].values()) and due==t["origin"]+j*TICK and
          x[:2]==[1+j%LANES,j//LANES] and 0<=k<keys and k%LANES==j%LANES and
          owner==shard(k.to_bytes(8,"little")+bytes(range(248)),4),"bad trace identity")
    if op==1:
        check(len(records)==1,"missing read")
        return stages(c,x,previous,tuple(records[0]))
    check(op==2 and 4<=len(records)<=11,"wrong publication")
    boundary = (12288 if keys==65536 else 300032)-512
    last = x[6]
    for i,(code,cid,lba,n,a,b) in enumerate(records):
        kind,q = divmod(code,64)
        check(0<=cid<4096 and q//16==owner and q%16 and last<=a<=b,
              "invalid target publication order")
        if i<len(records)-3:
            check(kind==1 and 1<=n<=32 and 2<=lba and lba+n<=boundary and b<=x[8],"bad data command")
        elif i==len(records)-2:
            check(kind==1 and n==1 and boundary<=lba<boundary+512 and b<=x[10],"bad metadata command")
        else:
            check(kind==2 and not n and not lba and b<=(x[11] if i==len(records)-1 else x[9]),
                  "bad flush")
        last = b
    return stages(c,x,previous,None)


def chain_detail(t,keys):
    sums = Counter()
    counts = Counter()
    previous = index = None
    for j,prior,c,x,records in t["chain"]:
        due,_,finish,_,op,_ = c
        check((prior<=due if previous is None else prior==previous>due and j==index+LANES),
              "not a continuous socket queue")
        free,parts = check_witness((j,prior,c,x,records),t,keys)
        name = "get" if op==1 else "set"
        counts[name] += 1
        counts[name+"_slow"] += finish-free>=GAP
        sums[name+"_device"] += sum(b-a for *_,a,b in records)
        for label,ns in zip(GET if op==1 else SET,parts,strict=True):
            sums[name+"_"+label] += ns
        sums[name] += finish-free
        index,previous = j,finish
    first_due = t["chain"][0][2][0]
    counts["last"] = finish-due
    counts["own"] = finish-free
    counts["span"] = finish-first_due
    check(op==1 and counts["last"]==max(w["get_max"] for w in t["windows"]) and
          sums["get"]+sums["set"]==counts["span"] and
          sums["get_device"]==sums["get_target"],"wrong longest GET")
    return counts,sums


def validate(row,t,client,watch):
    n = row["rate"]*row["seconds"]
    v = row["verified"]
    check(t["trace"]==row["trace"] and set(t["trace"])=={"server","client","owners","nvme"} and
          all(len(bytes.fromhex(d))==32 for d in t["trace"].values()),"different raw clocks")
    check(t["commands"]==dict(get=v["deadlines"]["gets"],set=n-v["deadlines"]["gets"]) and
          max(0,t["last_ns"]-row["seconds"]*10**9)==v["deadlines"]["drain_ns"] and
          len(t["windows"])==len(client)==row["seconds"],"changed schedule or incomplete drain")
    total = Counter()
    tail_own = 0
    for w,c,d in zip(t["windows"],client,t["tails"],strict=True):
        if d:
            check(0<d["reads"]<=w["late"] and d["reads"]==d["prior"]+d["own"]+d["combined"]-d["both"]
                  and min(d.values())>=0 and d["both"]<=min(d["prior"],d["own"])
                  and d["own"]<=w.get("get_slow",0) and d.get("shorter",0)<=d.get("queues",0)<=d["reads"],
                  "invalid tail counts")
            tail_own += d["own"]
        check(bool(d)==(w["get_max"]>=FLOOR),"missing threshold crossing")
        check(all(w.get(k,0)==c[b] for k,b in (("get","gets"),("set","sets"),("late","late"),
              ("blocked_ns","blocked_ns"),("other_ns","other_ns"),("own_late","own_late"),("get_max","max_ns")))
              and w["get_ns"]==w["rtt_ns"]+w["blocked_ns"]+w["other_ns"],"wrong arrival window")
        total.update(w)
    labels = {"get_"+k for k in GET}|{"set_"+k for k in SET}
    check(set(t["sums"])==labels and min(t["sums"].values())>=0 and
          set(t["first"])<=labels|{"get_prior","set_prior"} and
          set(t["late_own"])<=labels and t["commands"]==dict(get=total["get"],set=total["set"]) and
          sum(t["sums"]["get_"+s] for s in GET)==total["get_ns"]-total["blocked_ns"] and
          sum(t["sums"]["set_"+s] for s in SET)<=total["set_ns"] and
          sum(v for k,v in t["first"].items() if k.startswith("get_"))==total["late"] and
          sum(v for k,v in t["late_own"].items() if k.startswith("get_"))==total["own_late"],
          "unbalanced GET costs")
    r = t["replay"]
    check(set(r)==set(ARMS) and r["all"]==total["late"] and r["no_service"]==0 and
          all(0<=v<=r["all"] for v in r.values()) and
          r["storage"]<=r["get_io"]<=min(r["target"],r["to_target"],r["to_callback"]) and
          max(r["storage"],r["set"])<=r["publication"],"impossible replay ordering")
    io = row["load_io"]
    for i,b in enumerate(t["by_owner"]):
        check(t["read_counts"][i]+3==io["num_read_ops"][i] and
              (t["read_pages"][i]+10)*4096==io["bytes_read"][i] and
              t["write_pages"][i]*4096==io["bytes_written"][i] and
              b["end_page"]==row["loaded"][i]["ring_data_pages"]+2 and
              0<b["groups"]<=b["sets"]<=8*b["groups"] and min(b["target_ns"])>=0,
              "target and controller counters disagree")
    groups = sum(b["groups"] for b in t["by_owner"])
    target_ns = sum(sum(o["target_ns"]) for o in t["by_owner"])
    check(len(t["by_owner"])==4 and sum(b["sets"] for b in t["by_owner"])==total["set"] and
          0<target_ns<=total["commit_target_ns"]<=8*target_ns
          and groups==sum(o["commit_generations"] for o in row["loaded"])-4-v["preload"]["groups"]
          and t["target"]["flushes"]==2*groups and t["target"]["reads"]>=total["get"]
          and 2*groups<=t["target"]["writes"]<=groups+total["set"],"missing publication or barrier")
    check(len(t["slow"])==len(watch)==total["get_slow"]+total["set_slow"],"missing slow exchanges")
    for (slot,prev,c,x,read),event in zip(t["slow"],watch,strict=True):
        free,_ = stages(c,x,prev,tuple(read))
        check(c[2]-free>=GAP and x[:2]==[1+slot%LANES,slot//LANES]
              and c[0]==t["origin"]+slot*TICK and
              [slot,free-t["origin"],c[1]-t["origin"],c[2]-t["origin"]]==event[:4],
              "different slow exchange")
    check(tail_own==sum(c[4]==1 and c[2]-max(prev,c[0])>=FLOOR for _,prev,c,_,_ in t["slow"]),
          "wrong slow GET count")
    check(t["chain"],"empty trace of worst GET")
    counts,sums = chain_detail(t,row["keys"])
    check(("transport" in t)==("transport" in row) and ("transport" in row or "poll_group" not in row),
          "missing socket records")
    if "transport" in t:
        packed_path.validate(row,t)
    work = "target_work" in row
    check(work==("work" in t)==("target_calls" in t)==("waits" in t.get("transport",{})),
          "incomplete work trace")
    for k in ("get","set","chain_get","chain_set"):
        costs = sums if k.startswith("chain") else t["sums"]
        a,b,c,d,low = t["overlap"][k]
        check(min(a,b,c,d,low)>=0 and a+b+c+d==costs[k.removeprefix("chain_")+"_queue"] and low<=b+c,
              "wrong queue intersections")
    return counts,sums


def load_case(base,counter):
    row = json.loads(base.with_suffix(".json").read_text())
    stream = base.with_suffix(".txt.gz")
    pilot = row["seconds"]==5
    pages = audit(row,plan(counter,pilot),schedule(stream),pilot=pilot,timing=True)
    with gzip.open(stream,"rt",encoding="ascii") as f:
        next(f)
        check(next(f).startswith("PRELOAD "),"missing preload")
        windows = [fields(next(f).split()[1:]) for _ in range(row["seconds"])]
        watch = json.loads(next(l[6:] for l in f if l.startswith("WATCH ")))["exchanges"]
    return row,windows,watch,pages


def reconcile(t,pages):
    for b,(_,keys,groups,packed,sets,commits,data,*_) in zip(t["by_owner"],pages,strict=True):
        check((b["sets"],b["groups"],b["end_page"])==(sets,commits,data+2),
              "target diverged from routed load or commit generation")


def check_extents(raw,origin,pages,model):
    """Walk the write stream independently from the original load boundary."""
    next_page = [packed+2 for _,_,_,packed,*_ in model]
    next_gen = [groups+2 for _,_,groups,*_ in model]
    for offset in range(HEADER.size,len(raw),COMMAND.size):
        code,_,lba,n,a,_ = COMMAND.unpack_from(raw,offset)
        if a<origin or not 64<=code<128:
            continue
        owner = code%64//16
        if lba>=pages-512:
            check(n==1 and lba==pages-512+next_gen[owner]%512,"unexpected publication slot")
            next_gen[owner] += 1
        else:
            check(lba==next_page[owner] and lba+n<=pages-512,"discontinuous data after preload")
            next_page[owner] += n
    for i,_,groups,_,_,commits,data,*_ in model:
        check(next_page[i]==data+2 and next_gen[i]==groups+commits+2,"missing timed extent")


def archive(source,dest,counter):
    row,windows,watch,pages = load_case(source,counter)
    folder = source.with_suffix(".clocks")
    t = link(folder,row["seconds"],"transport" in row,"poll_group" in row,"target_work" in row)
    reconcile(t,pages)
    with (folder/"nvme").open("rb") as f,mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ) as raw:
        progress = packed_progress.gaps(raw,t)
        check_extents(raw,t["origin"],row["pages"],pages)
        if "target_work" in row:
            import packed_work
            t["work"] = packed_work.collect(row,t,(folder/"work").read_bytes(),
                                            source.with_suffix(".host.json").read_bytes(),raw)
    with (folder/"client").open("rb") as f,mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ) as raw:
        check(sha256(raw).hexdigest()==t["trace"]["client"],"different client clocks")
        check_histograms(raw,row["verified"])
        t["tails"] = tails(raw,t["origin"])
        if "target_work" in row:
            t["work"]["replay"] = packed_work.replay(t,CLIENT.iter_unpack(raw),row)
    t["overlap"] = overlaps(folder,t)
    # Validate the serialized form including tuples converted to lists.
    raw = json.dumps(t,separators=(",",":"),sort_keys=True).encode("ascii")
    validate(row,json.loads(raw),windows,watch)
    if "target_work" in row:
        packed_work.details(row,json.loads(raw),commands=progress["commands"])
    dest.mkdir(parents=True,exist_ok=True)
    prefix = dest/source.stem
    packed_progress.save(prefix.with_suffix(".gaps.json"),progress)
    with prefix.with_suffix(".timing.gz").open("xb") as handle:
        with gzip.GzipFile(filename="",fileobj=handle,mode="wb",mtime=0) as f:
            f.write(raw)
    for suffix in (".json",".txt.gz"):
        with prefix.with_suffix(suffix).open("xb") as f:
            f.write(source.with_suffix(suffix).read_bytes())
    print("Checked",prefix,flush=True,file=sys.stderr)


CASES = ("full","advance","advance2","full2")


def read(base,counter):
    row,windows,watch,pages = load_case(base,counter)
    with gzip.open(base.with_suffix(".timing.gz")) as f:
        t = json.load(f)
    reconcile(t,pages)
    counts,costs = validate(row,t,windows,watch)
    return row,t,windows,watch,counts,costs


def policy(row,independent):
    check(("advanced" in row)==independent,"wrong policy")
    if not independent:
        return 0,0,0,0
    owners = row["advanced"]
    check(len(owners)==4 and all(0<=o["independent_gets"]<=o["queued_commit_gets"]
          and o["independent_gets"]<=o["independent_checks"] and o["before_clean_gets"]>=0
          for o in owners),"impossible independent GET counters")
    total = tuple(sum(o[k] for o in owners) for k in
                  ("before_clean_gets","queued_commit_gets","independent_gets","independent_checks"))
    check(total[0]+total[1]<=row["verified"]["deadlines"]["gets"],"more resumed GETs than reads")
    return total


def ms(n):
    return f"{n/1e6:,.3f}"


def report(counter,folder=ARCHIVE):
    runs = {}
    summary,io,queues,chains,device,crossings = [],[],[],[],[],[]
    capacity = []
    # Each preload group writes its packed records and one descriptor.
    # Per owner there are also two guards and one initial descriptor.
    preload = PAGE*sum(groups+packed+3 for _,groups,packed,_,_ in plan(counter))
    for name in CASES:
        case = read(folder/name,counter)
        runs[name] = case
        r,t,windows,watch,counts,costs = case
        v = r["verified"]
        base = runs[CASES[0]][0]
        check(r["keys"]==4194304 and r["binaries"]==base["binaries"] and
              v["digest"]==base["verified"]["digest"] and v["history"]==base["verified"]["history"],
              "different binaries, keys or versions")
        summary.append([name,ms(v["get_p99_ns"]),ms(v["get_p999_ns"]),ms(v["timing"]["rtt_p99_ns"]),
                        v["late_gets"],sum(w["own_late"] for w in windows),
                        v["deadlines"]["missed_seconds"],ms(r["ready_ns"]),v["checked"]])
        target = t["target"]
        written = sum(r["load_io"]["bytes_written"])-preload
        check(target["writes"]*PAGE<=written<=32*target["writes"]*PAGE,
              "timed page count outside transfer bounds")
        payload = sum(int(width)*w["sets"] for width,w in v["widths"].items())
        large = v["widths"]["8192"]
        capacity.append([name,ms(large["p99_ns"]),large["late"],large["gets"]//100,
                         written,f"{written/payload:.2f}",r["reader_kib"]["VmHWM"],
                         f'{r["verify_ns"]/1e9:.2f}'])
        tail = sum(map(Counter,t["tails"]),Counter())
        crossings.append([name,*(tail[k] for k in ("reads","prior","own","both","combined","queues","shorter"))])
        io.append([name,*(target[k] for k in ("reads","writes","flushes")),
                   sum(o["groups"] for o in t["by_owner"]),*policy(r,name.startswith("advance"))])
        device.append([name,*(ms(sum(o["target_ns"][j] for o in t["by_owner"])) for j in range(4))])
        for k in ("get","set"):
            a,b,c,d,low = t["overlap"][k]
            queues.append([name+" "+k.upper(),*(ms(n) for n in (a+b+c+d,a,b,c,d,low))])
        chains.append([name,counts["get"],counts["set"],ms(counts["last"]),ms(counts["own"]),
                       ms(counts["span"]),ms(costs["get_queue"]),ms(costs["get_to_target"]),
                       ms(costs["get_device"]),ms(costs["set"]),ms(costs["set_device"])])
    check(len({case[0]["trace"]["client"] for case in runs.values()})==len(CASES),"repeated trace")
    table(["Run","GET p99 ms","p99.9 ms","Send to reply p99 ms","Late","Late after prior wait removed",
           "Missed seconds","Ready ms","Verified"],summary)
    table(["Run","Reads","Writes","Flushes","Commits","New arrivals","From queue","Passed a blocker","Checks"],io)
    table(["Run","8 KiB p99 ms","Late","Allowed","Timed bytes written","Bytes per value byte",
           "Reader peak KiB","Check s"],capacity)
    table(["Run","Data ms","First flush ms","Descriptor ms","Final flush ms"],device)
    table(["Run","GETs ≥47.186 ms","Prior","Own","Both","Combined only","Queues","All shorter"],crossings)
    table(["Run","GETs","SETs","Max GET ms","Own ms","Span ms","GET queue ms","To target ms",
           "Inside target ms","All SET ms","SET target ms"],chains)
    table(["Run","Wait ms","Commit only","Phase only","Both","Neither","Low CPU subset"],queues)
    for metric,label,stages_ in (("first","First crossing",("prior",*GET)),("sums","Time in ms",GET)):
        table([label,*CASES],[[stage,*[ms(r[1][metric]["get_"+stage]) if metric=="sums"
                                       else r[1][metric].get("get_"+stage,0) for r in runs.values()]]
                               for stage in stages_])
    table(["Removed",*CASES],[[("none" if arm=="all" else arm),*[r[1]["replay"][arm] for r in runs.values()]]
                              for arm in ARMS])
    packed_progress.compare(runs,folder)
    return runs


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="path to packed_pages")
    cli.add_argument("--record",type=Path,help="convert one fresh trial JSON and its clocks")
    cli.add_argument("--folder",type=Path,default=ARCHIVE,help="archive directory")
    args = cli.parse_args()
    if args.record:
        archive(args.record,args.folder,args.counter)
    else:
        report(args.counter,args.folder)
