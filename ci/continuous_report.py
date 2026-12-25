# SPDX-License-Identifier: BUSL-1.1
"""Replay one uninterrupted schedule and two interruptions, including all verified prefixes."""
import argparse
from dataclasses import asdict
import gzip
import json
from pathlib import Path

from sparse_epoch_report import Plan, ROOT, STRIDE, check, measure, table, validate_storage
from continuous import audit
from stream_check import fields

ARCHIVE = ROOT/"docs/results/continuous"


def validate(name,row,shape,preparation,summary):
    pilot,cut = name=="pilot",name!="full"
    p = Plan(65536,3,3) if pilot else Plan(1048576,4 if cut else 3,90)
    interrupt = 7 if pilot else 273 if cut else 0
    validate_schedule(row,shape,preparation,summary,p,interrupt,pilot=pilot)
    check(pilot or summary["replies"]>STRIDE,"missing extended workload")


def validate_schedule(row,shape,preparation,summary,p,interrupt,*,pilot=False,pages=45056,sector=4096):
    cut = interrupt!=0
    check(row["plan"]==asdict(p) and row["pages"]==(4608 if pilot else pages)
          and row["cut_second"]==interrupt and len(preparation)==p.epochs
          and summary["interrupted"]==cut and summary["inherited_gets"]>0
          and len(summary["boundaries"])==summary["windows"]//p.seconds,"wrong continuous workload")
    if cut:
        check(interrupt<=summary["windows"]<p.epochs*p.seconds
              and summary["windows"]*p.rate<=summary["replies"]<p.operations*p.epochs
              and 0<summary["unresolved"]<=p.clients*summary.get("pipeline_depth",1)
              and summary["pending_sets"]<=summary["unresolved"]
              and "p99_ns" not in summary,"incorrect interrupted client")
        if not pilot:
            samples = row["observed"]
            check(len(samples)==interrupt+1,"missing observer sample")
            previous = 0
            for now,wall,start,gap in samples:
                check(previous<=start<now and start>0,"bad observer order")
                check(start+gap<=now and gap>0 and wall>0,"bad observer gap")
                previous = now
    else:
        check(summary["replies"]==p.operations*p.epochs and summary["windows"]==p.seconds*p.epochs
              and summary["unresolved"]==summary["pending_sets"]==0
              and summary["boundaries"][-1]==summary["deadlines"]["final_backlog"]
              and summary["deadlines"]["gets"]+summary["acknowledged_sets"]==summary["replies"],
              "missing scheduled commands")
    validate_storage(row,shape,p,summary,0 if cut else 1,sector=sector)


def windows(path):
    with gzip.open(path/"epochs/stream.txt.gz","rt",encoding="ascii") as stream:
        for line in stream:
            if line.startswith("WINDOW "):
                yield fields(line.split()[1:])


def bursts(data):
    # At 16k/s a 1,000-command backlog represents 62.5 ms of arrivals.
    # Include the following second once to capture the drain.
    start = None
    for i,w in enumerate(data):
        if w["backlog"]>=1000:
            if start is None:
                start = i
        elif start is not None:
            yield data[start:i+1]
            start = None
    if start is not None:
        yield data[start:]


def burst_rows(name,data,observed=None):
    rows = []
    for group in bursts(data):
        start,end = group[0]["second"],group[-1]["second"]
        gap = seen = "–"
        if observed:
            # Reports are consumed in order. A late report can be
            # followed by a second one almost immediately.
            gap = f'{max(t[3] for t in observed[start:end+1])/1e6:.3f}'
            seen = f'{(observed[start][1]/1e9)%60:.3f}'
        rows.append([name,start,end,max(w["backlog"] for w in group),
                     sum(w["late"] for w in group),f'{sum(w["blocked_ns"] for w in group)/1e9:.3f}',
                     seen,gap])
    return rows


def report(counter,folder=ARCHIVE,*,pilot_only=False):
    runs = {}
    recovery,io = [],[]
    for name in (("pilot",) if pilot_only else ("pilot","full","cut")):
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        prep = []
        v = audit(path/"epochs",report=prep.append)
        shape = measure(counter,0,row["plan"]["keys"],4,2)
        validate(name,row,shape,prep,v)
        if runs:
            check(runs["pilot"][0]["binaries"]==row["binaries"],"different binaries")
        runs[name] = row,shape,prep,v
        verified = row["verification"]
        recovery.append([name,v["replies"],v["acknowledged_sets"],v["inherited_gets"],v["changed"],
                         v["pending_sets"],verified["pending_previous"],verified["pending_attempted"],
                         verified["checked"]])
        io.append([name,v["io"]["blocks"],f'{v["io"]["read_ns"]/1e6:.3f}',f'{v["io"]["max_ns"]/1e3:.3f}',
                   sum(row["written"]["bytes_written"]),sum(row["read"]["bytes_written"]),
                   f'{row["ready_ns"]/1e9:.3f}'])
    table(["Run","Replies","SETs","Earlier versions read","Changed IDs","Pending SETs","Previous","Attempted",
           "Checked"],recovery)
    table(["Run","Blocks","Block reads ms","Max block µs","Written B","Reopen writes B","Ready s"],io)
    if pilot_only:
        return runs
    _,_,prep,v = runs["full"]
    check(all(all(a[k]==b[k] for k in ("changed","queries","hits")) for a,b in zip(prep,runs["cut"][2])),
          "unmatched initial workload")
    table(["Interval","Changed IDs","Index B","Lookups","Hits","Lookup s","Preparation s"],
          [[r["epoch"],r["changed"],r["index_bytes"],r["queries"],r["hits"],
            f'{r["lookup_ns"]/1e9:.3f}',f'{r["prepare_ns"]/1e9:.3f}'] for r in prep])
    data = list(windows(folder/"full"))
    check(len(data)==270 and v["peak_backlog"]==max(w["backlog"] for w in data),"missing windows")
    intervals = []
    for i in range(3):
        group = data[i*90:(i+1)*90]
        worst = max(group,key=lambda w:w["backlog"])
        def total(k):
            return sum(w[k] for w in group)
        intervals.append([i,total("gets"),total("sets"),total("late"),total("late")-total("own_late"),
                          worst["second"],worst["backlog"],group[-1]["backlog"]])
    table(["Interval","GETs","SETs","Late GETs","Late only with wait","Peak second","Peak backlog",
           "End backlog"],intervals)
    worst = max(data,key=lambda w:w["backlog"])
    table(["Second","GETs","Late GETs","Backlog","Scheduled p99 ms","Reply p99 ms","Prior wait s"],
          [[w["second"],w["gets"],w["late"],w["backlog"],f'{w["p99_ns"]/1e6:.3f}',
            f'{w["rtt_p99_ns"]/1e6:.3f}',f'{w["blocked_ns"]/1e9:.3f}']
           for w in data if abs(w["second"]-worst["second"])<=2])
    observed = runs["cut"][0]["observed"]
    repeat = list(windows(folder/"cut"))[:len(observed)-1]
    check(len(repeat)==len(observed)-1,"missing repeat windows")
    table(["Run","First s","Last s","Peak backlog","Late GETs","Prior wait s","Seen s","Observer gap ms"],
          burst_rows("full",data)+burst_rows("cut",repeat,observed))
    return runs


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    cli.add_argument("--pilot-only",action="store_true")
    args = cli.parse_args()
    report(args.counter,args.folder,pilot_only=args.pilot_only)
