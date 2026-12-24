# SPDX-License-Identifier: BUSL-1.1
"""Reconcile target completion, polling and continuous socket histories."""
import argparse
from array import array
from bisect import bisect_right
from collections import Counter
import gzip
import hashlib
import json
import mmap
from pathlib import Path
import shutil

from compact_report import check, shard, table
from commit_trial import LIMIT, RECORD, REQUEST
from cache_schedule import generator
from pulse_report import SECOND, THRESHOLD, classify, overlaps
from version_watch import read_schedule
from versioned_pulse import load, predictions
from versioned_report import path as request_path, TARGET
from versioned_soak_report import ARCHIVE as BASE

ARCHIVE = BASE.parents[1]/"commit-timing"
TRIALS = (("control",5,True),("pilot",5,False),("long",270,False))
STAGES = ("Data","First flush","Descriptor","Final flush")
COMMANDS = (66,70,68,70)
PARTS = ("To target","At target","Next poll","Delivery","Consume")
LANES = 16


def stamp(v):
    """Same Linux monotonic domain for the two SPDK processes only."""
    op,issue,begin,done,poll,callback,consume,checks = v
    check(op in COMMANDS and 0 < issue <= begin <= done <= (poll or done) <= callback <= consume
          and 0 < checks <= 1<<20,
          "inconsistent write timing")
    return issue,begin,done,poll or done,callback,consume


def stages(group):
    n = len(group)
    check(n>=3 and tuple(v[0] for v in group[-3:])==COMMANDS[1:] and
          all(v[0]==66 for v in group[:-3]),"bad write/flush sequence")
    return [0]*(n-3)+[1,2,3]


def match(row, group):
    # The reactor records stage transitions after posting the next
    # command. A SET may share the whole publication with other SETs.
    check(len(group)>3 and row[6] <= group[0][1] and group[-1][6] <= row[11],
          "missing SET data or final barrier")
    for at,cmd in zip(row[7:11],(group[0],*group[-3:]),strict=True):
        check(cmd[1] <= at <= cmd[6],"request outside its command")


def expected(plan):
    # One byte per operation during packing only, zero for GETs.
    owners = [1+shard(k.to_bytes(8,"little")+bytes(range(248)),4) for k in range(plan["keys"])]
    result = bytearray(plan["seconds"]*plan["rate"])
    for lane in range(LANES):
        key,cohort = generator(42+lane),generator(1042+lane)
        for j in range(lane,len(result),LANES):
            base,n = (0,512) if cohort(32)%100 < 90 else (512,7680)
            k = base+key(32)%(n//LANES)*LANES+lane
            if key(32)%100 >= 85:
                result[j] = owners[k]
    return result


def opened(folder, meta, name):
    with (folder/"raw"/name).open("rb") as f:
        raw = mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ)
    check(hashlib.sha256(raw).hexdigest()==meta["inputs"][name],"trace identity changed")
    return raw


def index_sets(raw, expected_ops):
    by_owner = [[] for _ in range(4)]
    origins = [None]*LANES
    for i,row in enumerate(REQUEST.iter_unpack(raw)):
        lane = row[0]-1
        slot = row[1]*LANES+lane
        check(0 <= lane < LANES and slot < len(expected_ops) and expected_ops[slot] and
              origins[lane] in (None,row[3]),"unexpected SET, duplicate or route change")
        request_path(row,slot,False,expected_ops[slot]-1)
        origins[lane] = row[3]
        expected_ops[slot] = 0
        by_owner[row[4]].append((row[8],i))
    check(not any(expected_ops),"missing SET")
    for owner in by_owner:
        owner.sort()
    return by_owner


def account(raw, requests, ids, control, selected, transfers=None):
    state,n,qid,cid,sector,blocks,delayed,reserved = RECORD.unpack_from(raw)
    check(not state and 0<n<=LIMIT and len(raw)==(n+1)*RECORD.size and qid and
          (not reserved or transfers is not None) and not (sector or blocks) and
          delayed==(n//1024 if control else 0),
          "open, missing or damaged controller history")
    # Ordered SET markers avoid retaining a Python object per I/O.
    pos = groups = matched = last = previous = 0
    commands = []
    stats = [[0]*14 for _ in STAGES]
    ends = array("Q")
    samples = []
    for k in range(1,n+1):
        cmd = RECORD.unpack_from(raw,k*RECORD.size)
        op,start,begin,done,poll,callback,consume,checks = cmd
        check(max(previous,last) <= start,"publication overlap")
        previous = consume
        ends.append(consume)
        if control and k%1024==0:
            check(done-begin>=500000,"target missed injected delay")
        commands.append(cmd)
        if op!=70 or len(commands)<3 or commands[-2][0]!=68:
            continue
        groups += 1
        order = stages(commands)
        for index,v in zip(order,commands,strict=True):
            at = stamp(v)
            if transfers is not None and index==0:
                transfers.append(at[1]-at[0])
            ns = v[5]-v[1]
            s = stats[index]
            s[0] += 1
            s[1] += ns
            s[2] = max(s[2],ns)
            s[3] += ns>=TARGET
            s[4] += ns>=THRESHOLD
            s[5] += not v[4]
            s[6] += v[7]
            for part in range(5):
                s[7+part] += at[part+1]-at[part]
            s[12] += at[2]-at[1] >= TARGET
            s[13] += at[3]-at[2] >= TARGET
        members = 0
        first = commands[-3]
        while pos<len(ids) and ids[pos][0]<=first[6]:
            r = REQUEST.unpack_from(requests,ids[pos][1]*REQUEST.size)
            match(r,commands)
            last = max(last,r[11])
            slot = r[1]*LANES+r[0]-1
            if slot in selected:
                # Include all commands overlapping the earlier queue, even
                # when that part of the queue began halfway through an I/O.
                lo = bisect_right(ends,r[16] or r[5])
                prior = [RECORD.unpack_from(raw,(i+1)*RECORD.size) for i in range(lo,k-len(commands))]
                samples.append((slot,r,prior,commands))
            pos += 1
            members += 1
        check(members<=8,"oversized write group")
        matched += bool(members)
        commands = []
    check(not commands and pos==len(ids),"incomplete command chain")
    counts = dict(commands=n,groups=groups,matched=matched,sets=pos,delayed=delayed,stats=stats)
    if transfers is not None:
        counts.update(inline_data=reserved & 0xffffffff,three_pages=reserved >> 32)
    return counts,samples


def balanced(counts,owner,observed,control):
    n,groups,matched,sets,stats = (counts[k] for k in ("commands","groups","matched","sets","stats"))
    check(len(stats)==len(STAGES) and 0 < n <= LIMIT and n==sum(s[0] for s in stats) and
          groups==owner["commit_generations"]-1==stats[1][0]==stats[2][0]==stats[3][0] and
          2*groups==owner["nvme_flush_commands"] and matched==owner["async_commits"]-owner["keys"] and
          sets==matched+owner["joined_sets"] and counts["delayed"]==(n//1024 if control else 0)
          and sum(s[12] for s in stats)>=counts["delayed"]
          and sum(s[8] for s in stats)>=500000*counts["delayed"],
          "owner generation or barrier totals")
    for s in stats:
        check(len(s)==14 and all(type(x) is int and x>=0 for x in s) and
              s[1]==sum(s[7:11]) and s[2]<=s[1]<=s[2]*s[0] and
              bool(s[3])==(s[2]>=TARGET) and bool(s[4])==(s[2]>=THRESHOLD) and
              s[4]<=s[3]<=s[0]<=s[6]<=s[0]*(1<<20) and
              s[5]<=s[0] and max(s[12:])<=s[3] and
              s[12]*TARGET<=s[8] and s[13]*TARGET<=s[9],"inconsistent command components")
    flush = [a+b for a,b in zip(stats[1][:5],stats[3][:5])]
    flush[2] = max(stats[1][2],stats[3][2])
    check(observed==dict(data=stats[0][:5],descriptor=stats[2][:5],flush=flush),
          "independent INFO timing totals differ")


def select(plan,trace):
    read = read_schedule(LANES)
    _,workers,_,_ = classify(plan,trace)
    starts = [[a for a,_ in w] for w in workers]
    selected = {}
    for event in trace["exchanges"]:
        slot,ready,_,end,*_ = event
        if not read(slot):
            i = slot%LANES%len(workers)
            selected[slot] = (event,overlaps(starts[i],workers[i],ready,end))
    return selected


def pack(folder,dest,seconds,control):
    meta = json.loads((folder/"recording").read_text())
    check(meta["seconds"]==seconds and meta["control"] is control,"different schedule or calibration")
    src = folder/"protect-pulse-1"
    row,data,plan,_,trace = load(src,seconds)
    selected = select(plan,trace)
    owners,samples = [],[]
    transfers = array("Q") if "transport" in row else None
    with opened(folder,meta,"sets") as requests:
        ids = index_sets(requests,expected(plan))
        for i in range(4):
            with opened(folder,meta,f"owner{i}") as raw:
                parts,heads = account(raw,requests,ids[i],control,selected,transfers)
            balanced(parts,row["owners"][i],row["writes"][i],control)
            owners.append(parts)
            samples.extend(heads)
    check(sorted(s[0] for s in samples)==sorted(selected),"missing or repeated slow SET")
    if transfers is not None:
        ns = sorted(transfers)
        check(ns and sum(ns)==sum(c["stats"][0][7] for c in owners),"submission timing mismatch")
        meta.update(capsule=row["transport"]["in_capsule_data_size"],
                    transfer=dict(p50=ns[(len(ns)-1)//2],p99=ns[(len(ns)*99-1)//100],
                                  peak=ns[-1],late=sum(v>=TARGET for v in ns)))
    dest.mkdir()
    for name in ("result","client"):
        shutil.copyfile(src/name,dest/name)
    with gzip.GzipFile(filename=str(dest/"sets.gz"),mode="xb",mtime=0) as f:
        for event in sorted(samples):
            f.write((json.dumps(event,separators=(",",":"))+"\n").encode("ascii"))
    meta.update(owners=owners,digest=hashlib.sha256((dest/"sets.gz").read_bytes()).hexdigest())
    (dest/"summary").write_text(json.dumps(meta,sort_keys=True,separators=(",",":"))+"\n")
    print(dest.name,sum(v["commands"] for v in owners),"commands",len(samples),"slow SETs",flush=True)


def decompose(queue, group, row):
    """Disjoint receipt-to-issue and issue-to-ready costs on one owner."""
    start,issued,ready = row[16] or row[5],row[6],row[11]
    prev = 0
    for cmd in queue+group:
        stamp(cmd)
        check(prev<=cmd[1],"overlapping commands")
        prev = cmd[6]
    stages(group)
    match(row,group)
    check(all(c[6]>start and c[6]<=issued for c in queue),"unrelated command in queue interval")

    def cut(commands,lo,hi):
        sums = [0]*5
        for cmd in commands:
            points = [max(lo,min(t,hi)) for t in stamp(cmd)]
            for j in range(5):
                sums[j] += points[j+1]-points[j]
        left = hi-lo-sum(sums)
        check(left>=0,"command costs exceed owner interval")
        return [*sums,left]

    return cut(queue,start,issued),cut(group,issued,ready)


def summarize(folder, seconds,control):
    row,data,plan,_,trace = load(folder,seconds)
    selected = select(plan,trace)
    meta = json.loads((folder/"summary").read_text())
    check(meta["seconds"]==seconds and meta["control"] is control and
          hashlib.sha256((folder/"sets.gz").read_bytes()).hexdigest()==meta["digest"] and
          set(meta["inputs"])=={"sets","owner0","owner1","owner2","owner3"} and
          all(len(bytes.fromhex(h))==32 for h in meta["inputs"].values()),"incorrect recording or samples")
    totals = [[0]*14 for _ in STAGES]
    for record,owner,info in zip(meta["owners"],row["owners"],row["writes"],strict=True):
        balanced(record,owner,info,control)
        for s,t in zip(record["stats"],totals,strict=True):
            for i,v in enumerate(s):
                t[i] = max(t[i],v) if i==2 else t[i]+v
    check(sum(c["sets"] for c in meta["owners"])==data["commands"]-data["deadlines"]["gets"],
          "SET coverage")
    bins = [Counter(),Counter()]
    largest = {}
    components = [[Counter() for _ in range(6)] for _ in range(2)]
    owner_for = [shard(k.to_bytes(8,"little")+bytes(range(248)),4) for k in range(plan["keys"])]
    draws = [(generator(42+i),generator(1042+i)) for i in range(LANES)]
    next_slot = list(range(LANES))
    with gzip.open(folder/"sets.gz","rt",encoding="ascii") as f:
        for line in f:
            slot,r,previous,publication = json.loads(line)
            check(slot in selected,"duplicate or unrecorded SET head")
            event,gap = selected.pop(slot)
            lane = slot%LANES
            check(next_slot[lane]<=slot,"unordered slow writes")
            rng,cohort = draws[lane]
            while next_slot[lane]<=slot:
                base,n = (0,512) if cohort(32)%100<90 else (512,7680)
                key = base+rng(32)%(n//LANES)*LANES+lane
                get = rng(32)%100<85
                next_slot[lane] += LANES
            check(not get,"non-SET in publication sample")
            request_path(tuple(r),slot,False,owner_for[key])
            queue,own = decompose(previous,publication,r)
            late = event[5]
            c = bins[gap]
            c.update(n=1,late=late,wait=event[6],queue=sum(queue)>=THRESHOLD,own=sum(own)>=THRESHOLD,
                     target=queue[1]+own[1]>=THRESHOLD,poll=queue[2]+own[2]>=THRESHOLD,
                     server=r[12]-r[5]>=THRESHOLD)
            if not gap:
                received = r[18] or r[11]
                spans = {"To owner":(r[16] or r[5])-r[5],"Queue":sum(queue),"Publication":sum(own),
                         "Return":received-r[11],"Drain":r[12]-received}
                check(sum(spans.values())==r[12]-r[5],"lost server time")
                label = max(spans,key=spans.get) if sum(spans.values())>=THRESHOLD else "Server <5 ms"
                largest.setdefault(label,Counter()).update(heads=1,late=late,wait=event[6])
                for stages_,values in zip(components,(queue,own)):
                    for part,ns in zip(stages_,values):
                        part["ns"] += ns
                        if ns>=THRESHOLD:
                            part.update(long=1,late=late)
    check(not selected and sum(c["n"] for c in bins)==data["watch"]["exchanges"]-data["watch"]["get_exchanges"],
          "missing slow writes")
    return row,data,meta,totals,bins,components,largest,trace


def regions(name,trace):
    periods = predictions(trace["phase_ns"],270*SECOND)
    joint = classify(dict(seconds=270,clients=LANES),trace)[2]
    covered = sum(max(0,min(stop,b)-max(start,a)) for start,stop in joint for a,b in periods)
    for label,inside in (("Predicted",True),("Outside",False)):
        heads = [e for e in trace["exchanges"] if any(a<=e[1]<b for a,b in periods)==inside]
        ns = covered if inside else sum(y-x for x,y in joint)-covered
        yield (name,label,len(periods) if inside else 270-len(periods),f'{ns/1e6:.3f}',
               len(heads),sum(e[5] for e in heads))


def report(root=ARCHIVE):
    runs,free,identity,bands = [],[],set(),[]

    def arrivals(name,row,data,writes,delayed):
        d = data["deadlines"]
        unblocked = data["no_prior_wait"]
        split = unblocked["late_gets"]
        runs.append((name,data["commands"],data["commands"]-d["gets"],writes,
                     delayed,f'{data["get_p99_ns"]/1000:.1f}',
                     f'{data["get_p999_ns"]/1e6:.3f}',d["late"],d["missed_seconds"],
                     data["peak_backlog"],row["checked"]))
        free.append((name,d["late"]-unblocked["late_lower"],unblocked["late_lower"],
                     *(split[k] for k in ("dispatch_only","rtt_only","both","combined")),
                     f'{unblocked["p99_upper_ns"]/1000:.1f}'))
    for name,seconds,control in TRIALS:
        row,data,meta,totals,bins,components,largest,trace = summarize(root/name,seconds,control)
        identity.add(tuple(row[k] for k in ("client_binary","server_binary","target_binary")))
        arrivals(name,row,data,sum(s[0] for s in totals),sum(v["delayed"] for v in meta["owners"]))
    check(len(identity)==1 and all(len(bytes.fromhex(k))==32 for k in next(iter(identity))),"binary changed")
    base,plain,_,_,other = load(root/"baseline",270)
    check(base["settings"]==row["settings"] and all(plain[k]==data[k] for k in ("history","digest")) and
          all(base[k]!=row[k] for k in ("server_binary","client_binary")) and
          "writes" not in base and "target_binary" not in base,"different schedule or instrumented baseline")
    arrivals("baseline",base,plain,"—",0)
    bands.extend(regions("long",trace))
    bands.extend(regions("baseline",other))
    table(["Run","Commands","SETs","Writes + flushes","Delayed","GET p99 µs","GET p99.9 ms",
           "Late GETs","Missed seconds","Peak backlog","Cold checks"],runs)
    table(["Run","On time without prior wait","Still late","Before send only","Reply only","Both",
           "Combined","Adjusted p99 µs"],free)
    table(["Run","Clock region","Seconds","Joint gaps ms","Slow starts","Following late GETs"],bands)
    table(["Stage","Commands","≥250 µs","≥5 ms","Target ≥250 µs","Poll wait ≥250 µs",
           "Inside earlier poll","Max ms"],[(k,s[0],s[3],s[4],s[12],s[13],s[5],f'{s[2]/1e6:.3f}')
                 for k,s in zip(STAGES,totals)])
    table(["Stage",*PARTS,"Polls per command"],
          [(k,*(f'{v/s[0]/1000:.2f}' for v in s[7:12]),f'{s[6]/s[0]:.2f}') for k,s in zip(STAGES,totals)])
    table(["Client gap","Slow SETs","Server","Owner queue","Issue to ready","Target","Poll wait",
           "Following late GETs","Their prior wait s"],
          [(label,*(c[k] for k in ("n","server","queue","own","target","poll","late")),f'{c["wait"]/SECOND:.3f}')
           for label,c in zip(("No","Yes"),bins)])
    table(["Largest server interval","Slow SETs","Following late GETs","Their prior wait s"],
          [(label,c["heads"],c["late"],f'{c["wait"]/SECOND:.3f}')
           for label,c in sorted(largest.items(),key=lambda kv:-kv[1]["late"])])
    table(["Part","Queue ms","Queue ≥5 ms","Late followers","Issue to ready ms","Own ≥5 ms","Late followers"],
          [(name,f'{a["ns"]/1e6:.3f}',a["long"],a["late"],f'{b["ns"]/1e6:.3f}',b["long"],b["late"])
           for name,a,b in zip((*PARTS,"Outside commands"),*components,strict=True)])


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--pack",type=Path,nargs=2,metavar=("INPUT","OUTPUT"))
    cli.add_argument("--results",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    if args.pack:
        src,dest = args.pack
        dest.mkdir()
        for name,seconds,control in TRIALS:
            pack(src/name,dest/name,seconds,control)
        shutil.copytree(src/"baseline"/"protect-pulse-1",dest/"baseline")
        report(dest)
    else:
        report(args.results)
