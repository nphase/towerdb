# SPDX-License-Identifier: BUSL-1.1
"""Compare conservative paired-read wait estimates with every client timestamp."""
import argparse
import gzip
from hashlib import sha256
import json
from pathlib import Path
import struct

from paired_reads_report import (ARCHIVE, LANES, SLOT, SSD_FLOOR, check, check_waits, inspect,
                                 no_prior_wait, paired_mget_order, prior_floor, progress, table)
from cycle_ledger import layout, stream
from paired_queues import Exchange, QueueReport
from pcie_tail import bin_floor
from stall_report import client_records

# In schedule order. Omit fields that are deterministic from the plan.
TIMING = struct.Struct("<QQ")
COUNT = 12*16000


def pack(path,row):
    raw = (path/"requests").read_bytes()
    check(sha256(raw).hexdigest()==row["requests_sha256"],"changed client trace")
    records,stats = client_records((path/"client").read_text()+raw.decode("ascii"),capacity=True)
    check(all(row[k]==v for k,v in stats.items()),"different trace summary")
    last = [0]*LANES
    times = bytearray()
    for r in records:
        ready = max(last[r.lane-1],r.scheduled)
        times += TIMING.pack(r.sent-ready,r.finish-r.sent)
        last[r.lane-1] = r.finish
    return bytes(times)


def p99(values):
    return sorted(values)[(99*len(values)-1)//100]


def predecessors(plan,data,wait,slot):
    """Walk one connection back to its last command with no preceding wait."""
    period = LANES*SLOT
    peak = wait
    first = slot
    longest = dispatch = get = put = writes = 0
    while wait:
        first -= LANES
        check(first>=0,"wait before first request")
        delay,rtt = TIMING.unpack_from(data,first*TIMING.size)
        dispatch += delay
        if plan[first][1]:
            put += rtt
            writes += 1
        else:
            get += rtt
        longest = max(longest,delay+rtt)
        # A positive wait is exactly the preceding finish minus this
        # arrival, so the recurrence is invertible until a zero wait.
        wait += period-delay-rtt
        check(wait>=0,"negative preceding wait")
    commands = (slot-first)//LANES
    check(dispatch+get+put==peak+commands*period,"inconsistent previous replies")
    return [slot,first,commands-writes,writes,
            *(f"{ns/1e6:.6f}" for ns in (dispatch,get,put,commands*period,longest,peak))]


def replay(row,data,*,queues=None,index=None):
    summary,_,_ = inspect(row)
    check_waits(row,summary["late"])
    check(len(data)==COUNT*TIMING.size and not row["CAPACITY"]["refused"],"incomplete accepted schedule")
    calls = {s:(span,n,k) for s,_,span,_,n,k in progress(row)}
    actual = {s:[0,set()] for s in calls}
    last = [0]*LANES
    end_counts = [0]*12
    late = [0]*12
    waits = [0]*12
    issued = [0]*12
    elapsed,own = [],[]
    long = inherited = 0
    peak = None
    slow = 0
    digest = sha256()
    plan = stream(7820,COUNT)
    owners = layout(7820)
    lanes = [[] for _ in range(LANES)]
    for i,(dispatch,rtt) in enumerate(TIMING.iter_unpack(data)):
        lane = i%LANES
        due = i*SLOT
        second = i//16000
        previous = last[lane]
        ready = max(due,previous)
        sent = ready+dispatch
        finish = sent+rtt
        last[lane] = finish
        if queues is not None:
            key,write = plan[i]
            lanes[lane].append(Exchange(i,write,owners[key],ready,sent,finish))
        op = "SET" if plan[i][1] else "GET"
        slow += finish-ready>=SSD_FLOOR
        digest.update(f"CLIENT {lane+1} {i//LANES} {op} {due} {sent} {finish}\n".encode("ascii"))
        bucket = max(second,(finish-1)//10**9)
        if bucket<len(end_counts):
            end_counts[bucket] += 1
        if op=="SET":
            continue
        if peak is None or ready-due>peak[0]:
            peak = ready-due,i
        waits[second] += ready-due
        issued[second] += dispatch
        elapsed.append(finish-due)
        own.append(finish-ready)
        late[second] += finish-due>=250000
        if finish-due>=SSD_FLOOR:
            long += 1
            inherited += ready-due>=SSD_FLOOR
        s = second+1
        if s in calls and due<s*10**9-calls[s][0] and previous>s*10**9:
            actual[s][0] += 1
            actual[s][1].add(lane)
    check(digest.hexdigest()==row["requests_sha256"],"reconstructed trace hash")
    pending = 0
    for i,w in enumerate(row["windows"]):
        pending += 16000-end_counts[i]
        check((pending,waits[i],issued[i],late[i])==
              (w["backlog"],w["blocked_ns"],w["other_ns"],w["late"]),"wrong arrival window")
    observations = []
    for s,(span,n,k) in calls.items():
        measured,sockets = actual[s]
        check(measured>=n and len(sockets)>=k,"wait estimates exceed observed counts")
        observations.append([s,f"{span/1e6:.6f}",n,measured,k,len(sockets)])
    lower = prior_floor(row["GET"],row["windows"],row["GET_LATE"])
    bounds = no_prior_wait(row)
    residual = p99(own)
    misses = sum(v>=250000 for v in own)
    check(lower<=inherited and bounds["p99_lower_ns"]<=residual<=bounds["p99_upper_ns"] and
          bounds["late_lower"]<=misses<=bounds["late_upper"],"residual or wait outside bounds")
    rank = p99(elapsed)
    check(bin_floor(row["GET"]["p99_ns"])<=rank<=row["GET"]["p99_ns"],"wrong scheduled rank")
    if queues is not None:
        queues.add(index,row,lanes,long)
    return ([f"{rank/1e6:.6f}",summary["missed_seconds"],long,lower,inherited,
             f"{residual/1e6:.6f}",misses,slow],observations,predecessors(plan,data,*peak))


def report(folder=ARCHIVE/"trace",collect=None):
    if collect:
        folder.mkdir()
        rows = [json.loads((collect/name/"verified-trace").read_text()) for name in paired_mget_order()]
    else:
        rows = [json.loads(line) for line in (folder/"runs.jsonl").read_text().splitlines()]
    check([r["case"] for r in rows]==paired_mget_order(),"wrong trace order")
    check(len({r["requests_sha256"] for r in rows})==len(rows),"duplicate client trace")
    for key in ("latency","towerd"):
        check(len({r["sha256"][key] for r in rows})==1,"different binaries")
    results,overlap,chains = [],[],[]
    queues = QueueReport()
    for i,row in enumerate(rows,1):
        path = folder/f"{i}.bin.gz"
        if collect:
            inspect(row,collect)
            data = pack(collect/row["case"],row)
        else:
            with gzip.open(path,"rb") as f:
                data = f.read(COUNT*TIMING.size+1)
        stats,calls,chain = replay(row,data,queues=queues,index=i)
        if collect:
            path.write_bytes(gzip.compress(data,compresslevel=6,mtime=0))
        results.append([i,"Async" if row["info"]["async_mget"] else "Inline",*stats])
        chains.append([i,*chain])
        overlap.extend([i,*record] for record in calls)
    if collect:
        (folder/"runs.jsonl").write_text("".join(json.dumps(r,separators=(",",":"))+"\n" for r in rows))
    table(["Trace","Path","GET p99 ms","Missed seconds","Long GETs","Wait minimum","Actual long waits",
           "Residual p99 ms","Residual misses","Long after release"],results)
    table(["Trace","GET slot","First slot","Earlier GETs","Earlier SETs","Dispatch ms","GET RTT ms",
           "SET RTT ms","Spacing ms","Longest ms","Peak wait ms"],chains)
    if overlap:
        table(["Trace","Second","Interval ms","GET minimum","GETs","Socket minimum","Sockets"],overlap)
    queues.print_tables()
    return rows,results,overlap,chains


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--collect",type=Path,help="directory from mget-paired-trace")
    cli.add_argument("--folder",type=Path,help="new directory for collection or archive to replay")
    args = cli.parse_args()
    if args.collect and not args.folder:
        cli.error("supply a new destination with --folder")
    report(args.folder or ARCHIVE/"trace",args.collect)
