# SPDX-License-Identifier: BUSL-1.1
"""Check controller I/O, interrupted mixed records and live array traffic on 512-byte sectors."""
import argparse
import json
from pathlib import Path

from paired_reads_report import (ROOT, PLANS, MODES, audit, check, check_waits, inspect, inventory,
                                 measure, no_prior_wait, prior_floor, progress, table,
                                 validate as validate_paired)
from cycle_report import array_sector_order

ARCHIVE = ROOT/"docs/results/array-sectors"


def sockets(rows):
    order = [(engine,trim) for trim in MODES for engine in ("seastar","native")]
    check(len(rows)==len(order),"missing socket run")
    for r,(engine,trim) in zip(rows,order,strict=True):
        check(r["runtime"]==engine and r["trim"] is trim and 0<r["ttl"]<=600000 and
              r["mgets"]==2 and r["mget_paired"]==1 and r["mget_reads"]==4 and
              r["mget_shared"]==8 and r["mget_trimmed_reads"]==4*trim and
              r["mget_bytes_saved"]==12288*trim and
              r["mget_read_bytes"]==32768-12288*trim,"wrong socket evidence")


def traffic(rows,logs=None):
    check([r["case"] for r in rows]==array_sector_order(),"different live schedule")
    for key in ("towerd","latency","client","arrays"):
        check(len({r["sha256"][key] for r in rows})==(1 if key in ("towerd","latency") else 4),
              "changed binaries or duplicated run")
    data,waits = [],[]
    for i,(r,trim) in enumerate(zip(rows,MODES,strict=True),1):
        deadlines,overlap,elapsed = inspect(r,logs)
        check_waits(r,deadlines["late"])
        if logs:
            check(r==json.loads((logs/r["case"]/"verified").read_text()),"changed live record")
        residual = no_prior_wait(r)
        waits.append([i,deadlines["missed_seconds"],deadlines["most_late_gets"],
                      *(f'{r["GET"][key]/1e6:.3f}' for key in ("dispatch_p99_ns","rtt_p99_ns")),
                      residual["late_lower"],prior_floor(r["GET"],r["windows"],r["GET_LATE"]),
                      max((w[4] for w in progress(r)),default=0)])
        info = r["info"]
        owners = info["owners"]
        data.append(["Sectors" if trim else "Pages",f'{r["GET"]["p99_ns"]/1e6:.3f}',
                     deadlines["late"],f'{elapsed/1e6:.3f}',overlap,
                     sum(o["mget_read_bytes"] for o in owners),
                     sum(o.get("get_bytes_saved",0) for o in owners),r["CAPACITY"]["refused"],r["checked"]])
    table(["Path","GET p99 ms","Late GETs","Array p99 ms","GETs during arrays","Array bytes",
           "Single GET bytes saved","Refused SETs","Checked"],data)
    table(["Run","Seconds missed","Worst late count","Dispatch p99 ms","RTT p99 ms",
           "Late on RTT alone","Wait ≥47.185920 ms, minimum","Queued as all owners replied, minimum"],waits)


def validate(name,row,*inputs,plan=None,counts=(1,32)):
    check(row["sector_bytes"]==512,"different logical sector size")
    validate_paired(name,row,*inputs,sectors=True,plan=plan,counts=counts)
    start = row["target_start"]
    for i in range(4):
        # Only the target discovery reads precede the first aligned
        # page at startup. The writer does not shorten any request.
        for section in ("written","initial_device"):
            b = row[section]["bytes_read"][i]-start["bytes_read"][i]
            n = row[section]["num_read_ops"][i]-start["num_read_ops"][i]
            check(b>=4096*n>0 and b%4096==0,"unexpected partial read on writer")
    first = None
    for run in row["passes"]:
        trim = run["sector_gets"]
        c = run["counters"]
        s, = run["scans"]
        check(all(len(col)==4 and all(type(x) is int and x>=0 for x in col) for col in c.values()),
              "invalid owner counters")
        for field in ("get_sector_bytes","get_bytes_saved","trimmed_gets"):
            check((field in c)==trim,"unexpected single GET policy")
        if trim:
            check(c["get_sector_bytes"]==[512]*4,"wrong device sectors")
        full = []
        for i in range(4):
            n,t = c["mget_reads"][i],c["mget_trimmed_reads"][i]
            b,saved = c["mget_read_bytes"][i],c["mget_bytes_saved"][i]
            check(0<=t<=n and bool(t)==trim and b%512==saved%512==0 and
                  t*512<=saved<=t*7168 and b>=512*t+4096*(n-t) and
                  (b+saved)%4096==0 and n*4096<=b+saved<=n*12288,"wrong array byte count")
            full.append(b+saved)
            # The verifier checks uncertain IDs with a separate GET
            # and PTTL. Only the GET can be shortened.
            pending = s["owners"]["skipped"][i]
            points = c["trimmed_gets"][i] if trim else 0
            extra = c["get_bytes_saved"][i] if trim else 0
            pair_bytes = s["bytes_read"][i]-b+extra
            check(0<=points<=pending and points*512<=extra<=points*7168 and extra%512==0 and
                  pair_bytes%8192==0 and pending*8192<=pair_bytes<=pending*24576,
                  "controller bytes disagree with array and point reads")
        if s["workers"]==1:
            # With a single cursor the exact same batches must share and
            # retry the same extents. Only the submitted ranges may vary.
            current = (s["owners"],s["num_read_ops"],full,c["mget_shared"],c["mget_collisions"],
                       [s["bytes_read"][i]+c["mget_bytes_saved"][i]+
                        (c["get_bytes_saved"][i] if trim else 0) for i in range(4)])
            if first is None:
                first = current
            check(current==first,"different work for a fixed batch schedule")


def report(counter,folder=ARCHIVE,logs=None):
    socket_rows = [json.loads(line) for line in (folder/"sockets.jsonl").read_text().splitlines()]
    sockets(socket_rows)
    live = [json.loads(line) for line in (folder/"load.jsonl").read_text().splitlines()]
    traffic(live,logs)
    binaries = {key:live[0]["sha256"][key] for key in ("towerd","latency")}
    evidence,data = {},[]
    for name,(p,_,_) in PLANS.items():
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        check(row["binaries"]==binaries,"different executables")
        prep = []
        v = audit(path/"epochs",report=prep.append)
        inputs = row,measure(counter,0,p.keys,p.owners,2),prep,v,inventory(path,p,v)
        validate(name,*inputs)
        evidence[name] = inputs
        for r in row["passes"]:
            s, = r["scans"]
            c = r["counters"]
            data.append([name,s["workers"],"Sectors" if r["sector_gets"] else "Pages",
                         f'{s["elapsed_ns"]/1e9:.3f}',sum(s["num_read_ops"]),sum(s["bytes_read"]),
                         sum(c["mget_trimmed_reads"]),sum(c["mget_bytes_saved"])])
    check(evidence["full"][0]["verifier"]==evidence["pilot"][0]["verifier"],"changed verifier")
    table(["Run","Workers","Path","Scan s","Device reads","Device bytes","Shorter array reads",
           "Array bytes saved"],data)
    return socket_rows,live,evidence


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",type=Path)
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    cli.add_argument("--logs",type=Path)
    args = cli.parse_args()
    report(args.counter,args.folder,args.logs)
