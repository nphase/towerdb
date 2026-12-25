# SPDX-License-Identifier: BUSL-1.1
"""Check encrypted foreground traffic and read-only restarts with the same binaries."""
import argparse
import json
from pathlib import Path

from sparse_scan_report import (ROOT, Plan, audit, check, inventory, measure, table,
                                validate_io, validate_scans, validate_schedule)
from mget_report import inspect, paired_mget_order

ARCHIVE = ROOT/"docs/results/paired-reads"
PLANS = {"pilot": (Plan(65536,3,3),4608,7), "full": (Plan(1048576,4,20),45056,63)}
MODES = (False,True,True,False)


def traffic(rows,logs=None):
    check([r["case"] for r in rows]==paired_mget_order(),"wrong foreground order")
    for k in ("towerd","latency","client","arrays"):
        check(len({r["sha256"][k] for r in rows})==(1 if k in ("towerd","latency") else len(rows)),
              "binary changed or observation repeated")
    data = []
    for r in rows:
        d,count,p99 = inspect(r,logs)
        blocked = r["DISPATCH"]["blocked_ns"]
        check(0<=blocked<=r["GET_SUM"]["elapsed_ns"],"bad blocked time")
        data.append(["Async" if r["info"]["async_mget"] else "Inline",
                     *(f'{r["GET"][k]/1e6:.3f}' for k in ("p99_ns","dispatch_p99_ns","rtt_p99_ns")),
                     d["late"],f'{100*blocked/r["GET_SUM"]["elapsed_ns"]:.1f}%',
                     f'{p99/1e6:.3f}',count,r["CAPACITY"]["refused"],r["checked"]])
    table(["Path","GET p99 ms","Dispatch p99 ms","Round trip p99 ms","Late GETs","Blocked time",
           "Array p99 ms","GETs during arrays","Refused SETs","Checked"],data)


def validate(name,row,shape,prep,v,expected):
    p,pages,cut = PLANS[name]
    check(row["policy"]=="separate" and row["cleanup_window"]=="pages" and
          v["pipeline_depth"]==16 and len(bytes.fromhex(row["verifier"]))==32,
          "unexpected writer or verifier")
    validate_schedule(row,shape,prep,v,p,cut,pilot=name=="pilot",pages=pages)
    validate_io(row,shape,p,v,"pages",True)
    runs = row["passes"]
    check(len(runs)==4 and row["ready_ns"]==runs[0]["ready_ns"],"missing cold start")
    start = row["target_start"]
    check(start["bytes_written"]==[0]*p.owners and
          all(0<=4096*n<=b and b%4096==0 for n,b in zip(start["num_read_ops"],start["bytes_read"],strict=True)),
          "invalid target baseline")
    for k,values in row["read"].items():
        check(list(map(sum,zip(start[k],*(r["read"][k] for r in runs),strict=True)))==values,
              "controller totals differ")
    for r,enabled in zip(runs,MODES,strict=True):
        check(r["enabled"] is enabled and r["ready_ns"]>0 and ("counters" in r)==enabled and
              r["read"]["bytes_written"]==[0]*p.owners,"unexpected mode or changed image")
        validate_scans(dict(r,recovered=row["recovered"]),shape,p,v,expected,(32,))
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
