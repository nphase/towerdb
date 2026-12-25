# SPDX-License-Identifier: BUSL-1.1
"""Separate a partial stream from a deadline-triggered cold recovery."""
import argparse
from copy import deepcopy
from dataclasses import asdict
import json
from pathlib import Path

from ten_million_report import SSD_FLOOR, floor_p99, waiting
from sparse_scan_report import inventory, validate_scans
from sparse_epoch_report import validate_storage
from continuous_report import ROOT, Plan, audit, check, measure, table
from continuous import Replay, metadata
from stream_check import DeadlineCounts, check_version_window, fields
from page_reclaim_report import KINDS, interval, sample
from nvme_poll import EXTRA, HALVES, PARTS, difference

ARCHIVE = ROOT/"docs/results/drain-timeout"
PLAN = Plan(1048576,3,20)


def partial(lines,history,prep):
    # The expired control never recorded a receipt or socket prefixes.
    # Check schedule counts independently, without invoking a recovery audit.
    check(len(lines)==61 and len(history)==4 and history[0]==metadata(PLAN,16) and
          fields(lines[0].split())==Replay(PLAN,None,depth=16).header() and
          lines[1].startswith("PRELOAD "),"unexpected partial run")
    load = fields(lines[1].split()[1:])
    check(load["elapsed_ns"]>0 and (PLAN.keys+31)//32<=load["groups"]<=(PLAN.keys+48*PLAN.owners)//7,"incorrect preload")
    gets = [0]*60
    for index,r in enumerate(history[1:]):
        check(r["epoch"]==index and all(r[k]==prep[index][k] for k in ("changed","queries","hits")),
              "different projected workload")
        for lane in range(PLAN.clients):
            for slot,_,read in PLAN.lane(index,lane):
                gets[index*PLAN.seconds+slot//PLAN.rate] += read
    counts = DeadlineCounts()
    rss = backlog = 0
    data = []
    for i,line in enumerate(lines[2:]):
        check(line.startswith("WINDOW "),"unexpected record in incomplete stream")
        w = fields(line.split()[1:])
        check_version_window(w,i,gets[i],PLAN.rate,backlog,rss,counts)
        backlog,rss = w["backlog"],w["peak_kib"]
        data.append(w)
    return [len(data),counts.gets,len(data)*PLAN.rate-counts.gets,counts.late,
            sum(w["own_late"] for w in data),backlog,len(data)*PLAN.rate-backlog,
            sum(waiting(w,SSD_FLOOR) for w in data),f'{floor_p99(data)/1e9:.9f}']


def preload(row,shape):
    base = deepcopy(row)
    initial,loaded = (base[k] for k in ("initial_io","loaded_io"))
    for snap in (initial,loaded):
        check(snap["settings"].pop("nvme_poll_stats",None)==1 and len(snap["owners"])==4,
              "no polling breakdown")
    result,slow = [],[]
    for kind in KINDS:
        totals = {}
        prefix = "nvme_"+kind+"_"
        for a,b in zip(initial["owners"],loaded["owners"],strict=True):
            points = []
            for owner in (a,b):
                points.append({k[len(prefix):]:n for k,n in owner.items() if k.startswith(prefix)})
                for k in EXTRA:
                    owner.pop(prefix+k,None)
            check(not any(points[0].values()),"preload already started")
            for k,n in difference(*points).items():
                totals[k] = totals.get(k,0)+n
        n = totals["commands"]
        result.append([kind,n,totals["slow"],*(f'{totals[k]/n/1000:.2f}' if n else "–"
                                               for k in (*PARTS,"handoff_ns")),
                       totals["handoff_late"],totals["handoff_slow"]])
        counts = [totals[k] for k in HALVES]
        slow.append([kind,totals["slow"],totals["slow_gap"],*counts,totals["slow"]-sum(counts)])
    a,b = (sample(base,k,"pages") for k in ("initial_io","loaded_io"))
    check(row["initial_device"]["bytes_written"]==[3*4096]*4,"wrong device initialization")
    for i,owner in enumerate(shape["owners"]):
        d = interval(a[i],b[i])
        check(d["nvme_descriptor_commands"]==owner["groups"] and
              d["nvme_flush_commands"]==2*owner["groups"] and
              d["nvme_data_commands"]==owner["packed"]["commands"],"incorrect preload commands")
    return result,slow


def validate(row,shape,prep,v,expected):
    timeout = row["drain_timeout"]
    check(timeout["status"]==4 and timeout["limit_s"]==20 and timeout["elapsed_ns"]>=20_000_000_000
          and row["cut_second"] is None and row["plan"]==asdict(PLAN) and len(prep)==PLAN.epochs
          and row["policy"]=="separate" and row["cleanup_window"]=="pages" and row["pages"]==45056
          and not {"settled_io","publication","settlement","packing"}.intersection(row)
          and v["interrupted"] and v["pipeline_depth"]==16 and 0<v["windows"]<60 and "p99_ns" not in v
          and PLAN.rate*v["windows"]<=v["replies"]<PLAN.epochs*PLAN.operations
          and 0<v["pending_sets"]<=v["unresolved"]<=PLAN.clients*16 and
          len(bytes.fromhex(row["verifier"]))==32,"expected a deadline interruption")
    validate_scans(row,shape,PLAN,v,expected,(4,))
    validate_storage(row,shape,PLAN,v,0,native_only=True)
    return preload(row,shape)


def report(counter,folder=ARCHIVE):
    path = folder/"timed-cut"
    row = json.loads((path/"result.json").read_text())
    prep = []
    v = audit(path/"epochs",report=prep.append)
    shape = measure(counter,0,PLAN.keys,PLAN.owners,2)
    expected = inventory(path,PLAN,v)
    phases,slow = validate(row,shape,prep,v,expected)
    old = folder/"expired"
    lines = (old/"stream.txt").read_text().splitlines()
    history = [json.loads(l) for l in (old/"ledger.jsonl").read_text().splitlines()]
    control = partial(lines,history,prep)
    cold = row["verification"]
    table(["Windows","GETs","SETs","Late","Still late","Backlog","Finished by boundary",
           "Minimum waits ≥47.185920 ms","Slot wait p99 floor s"],[control])
    table(["Limit s","Confirmed","SETs","Distinct changes","Pending","Pending SETs","Old","Attempted",
           "Cold keys","Reopen writes B"],[[row["drain_timeout"]["limit_s"],v["replies"],v["acknowledged_sets"],
             v["changed"],v["unresolved"],v["pending_sets"],cold["pending_previous"],cold["pending_attempted"],
             cold["checked"],sum(row["read"]["bytes_written"])]])
    table(["Kind","Commands","Slow","Submit µs","Outside µs","Earlier µs","Final µs",
           "Handoff µs","Handoff ≥250 µs","Handoff ≥5 ms"],phases)
    table(["Kind","Slow","With gap","Submit","Outside","Earlier","Final","No majority"],slow)
    return row,shape,prep,v,expected,lines,history


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
