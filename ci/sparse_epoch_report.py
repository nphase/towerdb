# SPDX-License-Identifier: BUSL-1.1
"""Rebuild a sparse interruption ledger and check the four controller snapshots."""
import argparse
from dataclasses import asdict
import json
from pathlib import Path
import sys

from compact_report import check, table
from desktop_path import ROOT
from packed_footprint import measure
sys.path.insert(0,str(ROOT/"tools"))
from sparse_epochs import Plan, STRIDE, audit, pending_outcome

ARCHIVE = ROOT/"docs/results/sparse-epochs"


def validate(name,row,shape,history,summary):
    pilot = name=="pilot"
    p = Plan(65536,3,3) if pilot else Plan(1048576,4,90)
    cut = 1 if pilot else 3
    check(row["plan"]==asdict(p) and row["pages"]==(4608 if pilot else 45056) and
          row["cut_second"]==cut and len(history)==summary["epochs"]==p.epochs and
          summary["interrupted"] and all(e["inherited_gets"]>0 for e in history[1:]) and
          all(e["replies"]==p.operations for e in history[:-1]) and
          cut*p.rate<=history[-1]["replies"]<p.operations and
          0<=summary["pending_sets"]<=history[-1]["unresolved"]<=p.clients,
          "unexpected workload or interrupted prefix")
    check(pilot or sum(e["replies"] for e in history[:-1])>STRIDE,"missing extended workload")
    validate_storage(row,shape,p,summary,p.epochs-1)


def validate_storage(row,shape,p,summary,snapshots,*,sector=4096,native_only=False):
    v = row["verification"]
    keys = summary.get("pending_keys",summary["pending_sets"])
    extra = {}
    if "pipeline_depth" in summary:
        observed = dict(v.get("pending_observed",[]))
        extra = pending_outcome(summary.get("pending_writes",[]),observed)
        check(type(v["pending_published"]) is int and len(observed)==keys and
              v["pending_attempted"]==sum(bool(n) for n in observed.values()),"inconsistent published prefix")
    check(v["checked"]==p.keys and v["pending_attempted"]+v["pending_previous"]==keys
          and min(v["pending_attempted"],v["pending_previous"])>=0 and
          v==dict(summary,checked=p.keys,pending_previous=v["pending_previous"],
                  pending_attempted=v["pending_attempted"],**extra),"inconsistent recovery")
    check(len(row["images"])==len(set(row["images"]))==4 and set(row["binaries"])=={"towerd","latency"}
          and all(len(bytes.fromhex(h))==32 for h in [*row["images"],*row["binaries"].values()])
          and row["ready_ns"]>0,"invalid image or executable evidence")
    completed = row["completed"]
    check(shape["count"]==p.keys and len(completed)==snapshots and len(row["recovered"])==4 and
          all(len(s)==4 for s in completed),"missing storage owner")
    for event in ("written","read"):
        io = row[event]
        check(set(io)=={"bytes_written","bytes_read","num_read_ops"} and all(len(v)==4 for v in io.values())
              and all(type(n) is int and n>=0 for v in io.values() for n in v),"bad device sample")
        for n,r,w in zip(io["num_read_ops"],io["bytes_read"],io["bytes_written"],strict=True):
            check(r>=sector*n>0 and r%sector==w%4096==0 and (w==0)==(event=="read"),"wrong device traffic")
    for i,owner in enumerate(shape["owners"]):
        old = None
        for j,obs in enumerate([*(stage[i] for stage in completed),row["recovered"][i]]):
            check(obs["keys"]==owner["keys"] and 0<obs["ring_data_pages"]<=row["pages"]-514 and
                  obs["commit_generations"]>owner["groups"] and
                  (old is None or obs["commit_generations"]>=old["commit_generations"]),
                  "wrong route count or publication generation")
            if j<len(completed):
                check(0<obs["ring_relocated_pages"]<=obs["ring_retired_pages"] and
                      4096*obs["pages_written"]<=row["written"]["bytes_written"][i] and
                      (not old or all(obs[k]>=old[k] for k in ("ring_retired_pages","ring_relocated_pages",
                                                              "ring_wraps","pages_written","probe_reads"))),
                      "inconsistent recycling or writes")
            old = obs
        # A native-only scan can share one page among up to seven
        # adjacent keys. Require the independently checked batch ledger
        # as well as a read for each unresolved ID verified separately.
        minimum = owner["keys"]
        if native_only:
            check(len(row["scans"])==1 and row["scans"][0]["workers"]>0,"expected one native scan")
            counts = row["scans"][0]["owners"]
            minimum = counts["batches"][i]+counts["skipped"][i]
            check(minimum>=(owner["keys"]+6)//7 and row["scans"][0]["num_read_ops"][i]>=minimum,
                  "missing native scan reads")
        check(not old["pages_written"] and row["read"]["num_read_ops"][i]>=minimum,
              "missing cold reads or storage changed")
    check(not completed or p.keys==65536 or min(o["ring_retired_pages"] for o in completed[-1])>=row["pages"]-514,
          "not all owners reused a log")


def report(counter,folder=ARCHIVE,*,pilot_only=False):
    intervals,storage,recovery = [],[],[]
    builds = None
    trials = {}
    for name in (("pilot",) if pilot_only else ("pilot","full")):
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        history = []
        summary = audit(path/"epochs",report=history.append)
        shape = measure(counter,0,row["plan"]["keys"],4,2)
        validate(name,row,shape,history,summary)
        if builds is not None:
            check(row["binaries"]==builds,"different client or server")
        builds = row["binaries"]
        trials[name] = row,shape,history,summary
        for e in history:
            done = "p99_ns" in e
            intervals.append([name,e["epoch"],e["replies"]-e["sets"],e["sets"],e["changed"],
                              e["inherited_gets"],e["updated_gets"],e.get("late_gets","cut"),
                              f'{e["p99_ns"]/1e6:.3f}' if done else "cut",
                              f'{e["rtt_p99_ns"]/1e6:.3f}' if done else "cut",
                              e.get("client_peak_kib","cut")])
        v = row["verification"]
        last = row["completed"][-1]
        spans = min(o["ring_retired_pages"] for o in last)/(row["pages"]-514)
        storage.append([name,row["pages"],f"{spans:.2f}",sum(o["ring_wraps"] for o in last),
                        sum(row["written"]["bytes_written"]),sum(row["read"]["bytes_written"]),
                        f'{row["ready_ns"]/1e9:.3f}'])
        recovery.append([name,v["replies"],v["acknowledged_sets"],v["changed"],v["inherited_gets"],
                         v["pending_sets"],v["pending_previous"],v["pending_attempted"],v["checked"]])
    table(["Run","Interval","GETs","SETs","IDs changed","Prior reads","Updated reads","Late GETs",
           "GET p99 ms","Reply p99 ms","Peak KiB"],intervals)
    table(["Run","Pages/owner","Min spans","Wraps","Controller bytes written","Reopen writes B","Ready s"],storage)
    table(["Run","Replies","SETs","IDs changed","Prior reads","Pending SETs","Previous","Attempted","Checked"],recovery)
    return trials


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    cli.add_argument("--pilot-only",action="store_true")
    args = cli.parse_args()
    report(args.counter,args.folder,pilot_only=args.pilot_only)
