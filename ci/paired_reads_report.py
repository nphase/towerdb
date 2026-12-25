# SPDX-License-Identifier: BUSL-1.1
"""Check encrypted foreground traffic and read-only restarts with the same binaries."""
import argparse
import json
from pathlib import Path

from sparse_scan_report import (ROOT, Plan, audit, check, inventory, measure, table,
                                validate_io, validate_scans, validate_schedule)
from mget_report import inspect, paired_mget_order, PERIOD
from mget_watch import LANES, SLOT
from pcie_wait import no_prior_wait
from poll_report import prior_floor, SSD_FLOOR
from stream_check import check_waits

ARCHIVE = ROOT/"docs/results/paired-reads"
PLANS = {"pilot": (Plan(65536,3,3),4608,7), "full": (Plan(1048576,4,20),45056,63)}
MODES = (False,True,True,False)


def concurrent_waits(w,previous,span):
    """GETs due in this second whose preceding reply is still outstanding at its end."""
    # Remove every possible carry-in, every arrival in the suffix and
    # the first unfinished command on each serial connection. All other
    # eligible arrivals have an unfinished predecessor on their socket.
    n = w["backlog"]-previous-span//SLOT-LANES
    # Each contiguous stretch of m commands on a socket has >= floor(17m/20)
    # GETs. Allow up to 19/20 of rounding loss on each of the 20 sockets.
    reads = max(0,(17*n-19*LANES+19)//20)
    if not reads:
        return 0,0
    # Such a GET must have age strictly between span and the maximum
    # scheduled GET latency in its arrival second. Age can equal one
    # second for a slot due exactly at the start of that second.
    period = LANES*SLOT
    slots = (min(w["max_ns"]-1,10**9)-span+period-1)//period
    cap = 17*(slots//20)+min(17,slots%20)
    check(cap>0 and reads<=min(w["late"],LANES*cap) and reads*span<=w["blocked_ns"],
          "impossible number of unfinished reads")
    return reads,(reads+cap-1)//cap


def progress(row):
    # Both streams use the same guest monotonic clock and schedule origin.
    # A completed call includes checking the returned values and lifetimes.
    times = [(i*PERIOD+sent,i*PERIOD+done,i%4)
             for i,(sent,done) in enumerate(row["arrays"]["times"])]
    last = 0
    previous = 0
    for w in row["windows"]:
        end = w["second"]*10**9
        while last<len(times) and times[last][1]<=end:
            last += 1
        check(0<=w["backlog"]<=previous+16000,"impossible backlog")
        if last>=4:
            # The last four serial arrays rotate through all four owners.
            # Include only calls entirely inside this suffix of the second.
            span = max(SSD_FLOOR,end-times[last-4][0])
            if span<10**9:
                reads,lanes = concurrent_waits(w,previous,span)
                if reads:
                    calls = [0]*4
                    for start,_,owner in reversed(times[:last]):
                        if start<end-span:
                            break
                        calls[owner] += 1
                    yield w["second"],w["backlog"],span,calls,reads,lanes
        previous = w["backlog"]


def traffic(rows,logs=None):
    check([r["case"] for r in rows]==paired_mget_order(),"wrong foreground order")
    for k in ("towerd","latency","client","arrays"):
        check(len({r["sha256"][k] for r in rows})==(1 if k in ("towerd","latency") else len(rows)),
              "binary changed or observation repeated")
    data,delays,overlap = [],[],[]
    for i,r in enumerate(rows,1):
        d,count,p99 = inspect(r,logs)
        check_waits(r,d["late"])
        long_waits = prior_floor(r["GET"],r["windows"],r["GET_LATE"])
        residual = no_prior_wait(r)
        delays.append([i,long_waits,residual["late_lower"],
                       f'{residual["p99_lower_ns"]/1e6:.6f}',f'{residual["p99_upper_ns"]/1e6:.6f}'])
        for second,backlog,span,calls,reads,lanes in progress(r):
            overlap.append([i,second,backlog,f'{span/1e6:.6f}',"/".join(map(str,calls)),reads,lanes])
        blocked = r["DISPATCH"]["blocked_ns"]
        check(0<=blocked<=r["GET_SUM"]["elapsed_ns"],"bad blocked time")
        data.append(["Async" if r["info"]["async_mget"] else "Inline",
                     *(f'{r["GET"][k]/1e6:.3f}' for k in ("p99_ns","dispatch_p99_ns","rtt_p99_ns")),
                     d["late"],f'{100*blocked/r["GET_SUM"]["elapsed_ns"]:.1f}%',
                     f'{p99/1e6:.3f}',count,r["CAPACITY"]["refused"],r["checked"]])
    table(["Path","GET p99 ms","Dispatch p99 ms","Round trip p99 ms","Late GETs","Blocked time",
           "Array p99 ms","GETs during arrays","Refused SETs","Checked"],data)
    table(["Run","Minimum GETs waiting ≥47.185920 ms","Late on RTT alone","Residual p99 low ms","Residual p99 high ms"],delays)
    table(["Run","Second","Backlog","Interval ms","Arrays by owner","Queued GETs ≥","Sockets ≥"],overlap)


def validate(name,row,shape,prep,v,expected,*,sectors=False,plan=None,counts=(1,32)):
    p,pages,cut = PLANS[name] if plan is None else plan
    check(row["policy"]=="separate" and row["cleanup_window"]=="pages" and
          v["pipeline_depth"]==16 and len(bytes.fromhex(row["verifier"]))==32,
          "unexpected writer or verifier")
    unit = 512 if sectors else 4096
    validate_schedule(row,shape,prep,v,p,cut,pilot=name=="pilot",pages=pages,sector=unit)
    validate_io(row,shape,p,v,"pages",True,sector=unit)
    runs = row["passes"]
    order = [(True,n,trim) for n in counts for trim in MODES] if sectors else [(m,32,None) for m in MODES]
    check(len(runs)==len(order) and row["ready_ns"]==runs[0]["ready_ns"],"missing cold start")
    start = row["target_start"]
    check(start["bytes_written"]==[0]*p.owners and
          all(0<=unit*n<=b and b%unit==0 for n,b in zip(start["num_read_ops"],start["bytes_read"],strict=True)),
          "invalid target baseline")
    for k,values in row["read"].items():
        check(list(map(sum,zip(start[k],*(r["read"][k] for r in runs),strict=True)))==values,
              "controller totals differ")
    for r,(enabled,workers,trim) in zip(runs,order,strict=True):
        check(r["enabled"] is enabled and r["ready_ns"]>0 and ("counters" in r)==enabled and
              r.get("sector_gets") is trim and r["read"]["bytes_written"]==[0]*p.owners,
              "unexpected mode or changed image")
        validate_scans(dict(r,recovered=row["recovered"]),shape,p,v,expected,(workers,),
                       sector=unit if trim else 4096)
        s, = r["scans"]
        owners = s["owners"]
        # Workers claim different blocks and each may end with a partial batch.
        check(owners["id_sum"]==runs[0]["scans"][0]["owners"]["id_sum"],"scan coverage changed")
        if enabled:
            c = r["counters"]
            check(c["mget_paired"]==c["mgets"]==owners["batches"] and
                  c["gets_during_mget"]==[0]*p.owners,"incomplete paired scan")
            # Each uncertain ID gets an ordinary GET and PTTL after the
            # scan. The uncached server reads each of these separately.
            for i in range(p.owners):
                reads,shared = c["mget_reads"][i],c["mget_shared"][i]
                check(reads>=owners["batches"][i] and shared>=0 and
                      reads+shared==owners["checked"][i]+c["mget_collisions"][i] and
                      reads+2*owners["skipped"][i]==s["num_read_ops"][i],
                      "unexplained read or missing key")


def report(counter,folder=ARCHIVE,logs=None):
    if logs:
        rows = [json.loads((logs/name/"verified").read_text()) for name in paired_mget_order()]
        if (folder/"load.jsonl").exists():
            check(rows==[json.loads(line) for line in (folder/"load.jsonl").read_text().splitlines()],
                  "archived rows differ from original runs")
    else:
        rows = [json.loads(line) for line in (folder/"load.jsonl").read_text().splitlines()]
    traffic(rows,logs)
    binaries = {k:rows[0]["sha256"][k] for k in ("towerd","latency")}
    evidence,data = {},[]
    for name,(p,_,_) in PLANS.items():
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        check(row["binaries"]==binaries,"server or load generator changed")
        prep = []
        v = audit(path/"epochs",report=prep.append)
        shape = measure(counter,0,p.keys,p.owners,2)
        expected = inventory(path,p,v)
        validate(name,row,shape,prep,v,expected)
        evidence[name] = row,shape,prep,v,expected
        for r in row["passes"]:
            s, = r["scans"]
            data.append([name,"Async" if r["enabled"] else "Inline",
                         *(f'{n/1e9:.3f}' for n in (r["ready_ns"],s["elapsed_ns"],s["total_ns"])),
                         sum(s["owners"]["batches"]),sum(s["num_read_ops"]),sum(s["bytes_read"])])
    check(evidence["pilot"][0]["verifier"]==evidence["full"][0]["verifier"],"different verifier")
    table(["Run","Path","Open s","Scan s","Audit s","Batches","Reads","Bytes read"],data)
    return rows,evidence


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",type=Path)
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    cli.add_argument("--logs",type=Path)
    options = cli.parse_args()
    report(options.counter,options.folder,options.logs)
