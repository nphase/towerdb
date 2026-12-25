# SPDX-License-Identifier: BUSL-1.1
"""Rebuild each confirmed prefix and reconcile owner, scan and controller totals."""
import argparse
import gzip
from itertools import islice
import json
from pathlib import Path

from continuous_report import Plan, ROOT, STRIDE, audit, check, fields, measure, table, validate_schedule
from cycle_ledger import MASK, shard
from page_reclaim_report import validate_io
from native_scan import coverage

ARCHIVE = ROOT/"docs/results/sparse-scan"
PLANS = {"pilot":(Plan(65536,3,3),4608,7),"full":(Plan(1048576,3,20),45056,0),
         "large":(Plan(9437184,4,20),405504,63)}
SAMPLES = ("checked","changed","skipped","batches","id_sum","version_sum")


def inventory(path,p,v,*,prior_keys=8650752):
    # The client checks consecutive replies on each connection. Regenerate
    # the final confirmed version in memory here, independent of the
    # verifier's SQLite cursor and C++ block boundaries.
    with gzip.open(path/"epochs/stream.txt.gz","rt",encoding="ascii") as stream:
        lengths = [fields(l.split()[1:])["replies"] for l in stream if l.startswith("PREFIX ")]
    check(len(lengths)==p.clients and sum(lengths)==v["replies"],"bad prefix lengths")
    latest = {}
    sets = 0
    for lane,left in enumerate(lengths):
        for epoch in range(p.epochs):
            count = min(left,p.operations//p.clients)
            for slot,k,read in islice(p.lane(epoch,lane),count):
                if not read:
                    latest[k] = STRIDE*epoch+slot+1
                    sets += 1
            left -= count
            if not left:
                break
        check(not left,"extra replies")
    check(sets==v["acknowledged_sets"] and len(latest)==v["changed"],"wrong confirmed versions")
    suffix = bytes(range(248))
    def owner(k):
        return shard(k.to_bytes(8,"little")+suffix,p.owners)
    counts,sums,skipped = ([0]*p.owners for _ in range(3))
    for k,version in latest.items():
        i = owner(k)
        counts[i] += 1
        sums[i] = (sums[i]+version)&MASK
    for k in {k for lane in v.get("pending_writes",[]) for k,_ in lane}:
        skipped[owner(k)] += 1
    return dict(changed=counts,version_sum=sums,skipped=skipped,
                high=sum(k>=prior_keys for k in latest),highest=max(latest))


def validate(name,row,shape,prep,v,expected):
    p,pages,cut = PLANS[name]
    check(row["policy"]=="separate" and row["cleanup_window"]=="pages" and
          v.get("pipeline_depth",0)==(16 if cut else 0) and
          len(bytes.fromhex(row["verifier"]))==32,"wrong verifier or writer")
    validate_schedule(row,shape,prep,v,p,cut,pilot=name=="pilot",pages=pages)
    validate_io(row,shape,p,v,"pages",bool(cut))
    order = {"pilot":(0,1,4,4,1,0),"full":(0,1,4,8,16,32,64,64,32,16,8,4,1,0),"large":(4,0)}[name]
    validate_scans(row,shape,p,v,expected,order)
    return sum(old["packed"]["pages"] for old in shape["owners"])


def validate_scans(row,shape,p,v,expected,order,*,sector=4096):
    start,end = row["startup_io"],row["read"]
    check(len(row["scans"])==len(order) and set(start)==set(end) and
          all(len(values)==p.owners and all(type(n) is int and n>=0 for n in values)
              for values in start.values()) and start["bytes_written"]==[0]*p.owners,
          "missing scan or writes on reopen")
    for n,b,o in zip(start["num_read_ops"],start["bytes_read"],row["recovered"],strict=True):
        check(b%4096==0 and b>=4096*max(n,o["ring_data_pages"]) and n>0,"incomplete cold open")
    for k in ("num_read_ops","bytes_read"):
        columns = [start[k]]+[s[k] for s in row["scans"]]
        check(all(len(c)==p.owners and all(type(n) is int and n>0 for n in c) for c in columns) and
              list(map(sum,zip(*columns,strict=True)))==end[k],"target and scan totals disagree")
    keys = [o["keys"] for o in shape["owners"]]
    first = None
    for workers,s in zip(order,row["scans"],strict=True):
        check(type(s["workers"]) is int and s["workers"]==workers and
              ("owners" in s)==bool(workers) and
              all(type(s[k]) is int for k in ("total_ns","elapsed_ns")) and
              0<s["elapsed_ns"]<=s["total_ns"],"incorrect scan path or timing")
        for n,b,k in zip(s["num_read_ops"],s["bytes_read"],keys,strict=True):
            check(b%sector==0 and b>=sector*n and n>=((k+6)//7 if workers else 2*k),
                  "incomplete controller scan")
        if not workers:
            continue
        counts = s["owners"]
        check(set(counts)==set(SAMPLES) and all(len(a)==p.owners and
              all(type(n) is int and n>=0 for n in a) for a in counts.values()),"invalid scan fields")
        raw = "\n".join(" ".join(map(str,[i,*(counts[k][i] for k in SAMPLES)])) for i in range(p.owners))
        coverage(raw,p.keys,p.owners,workers,v["changed"],v.get("pending_keys",0),sum(expected["version_sum"]))
        check(all(counts[k]==expected[k] for k in ("changed","skipped","version_sum")) and
              all(counts["checked"][i]+counts["skipped"][i]==n for i,n in enumerate(keys)),
              "worker routing disagrees with confirmed IDs")
        if first is None:
            first = counts["id_sum"]
        check(counts["id_sum"]==first,"different ID coverage")


def retired(row):
    # After preload only a group of <=8 SETs or one twelve-page cleanup
    # can be outstanding per owner. Charge a descriptor and three pages
    # for each of eight records, even if the last command never reached
    # the controller. The ring data count already excludes wrap padding.
    slack = 25 if row["cut_second"] else 0
    return [max(0,n//4096-2-o["commit_generations"]-o["ring_data_pages"]-slack)
            for n,o in zip(row["written"]["bytes_written"],row["recovered"],strict=True)]


def report(counter,folder=ARCHIVE):
    builds = None
    evidence,recovery,storage,traffic = {},[],[],[]
    for name,(p,_,_) in PLANS.items():
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        prep = []
        v = audit(path/"epochs",report=prep.append)
        shape = measure(counter,0,p.keys,p.owners,2)
        expected = inventory(path,p,v)
        pages = validate(name,row,shape,prep,v,expected)
        common = row["binaries"],row["verifier"]
        if builds is None:
            builds = common
        check(common==builds,"different executables")
        evidence[name] = row,shape,prep,v,expected
        cold = row["verification"]
        recovery.append([name,v["replies"],v["acknowledged_sets"],v["changed"],expected["high"],expected["highest"],
                         v["unresolved"],v["pending_sets"],cold["pending_previous"],cold["pending_attempted"],
                         cold["checked"]])
        lower = retired(row)
        storage.append([name,row["pages"],pages,sum(lower),min(lower),
                        sum(o["ring_data_pages"] for o in row["recovered"]),
                        f'{row["ready_ns"]/1e9:.3f}',sum(row["read"]["bytes_written"])])
        for i,s in enumerate(row["scans"],1):
            elapsed = s["elapsed_ns"]
            traffic.append([name,i,s["workers"] or "Python",f'{elapsed/1e9:.3f}',f'{s["total_ns"]/1e9:.3f}',
                            round(p.keys*1e9/elapsed),sum(s["num_read_ops"]),sum(s["bytes_read"])])
    table(["Run","Replies","SETs","Changed IDs","Above prior range","Highest changed ID","Unresolved","Pending SETs",
           "Old IDs","New IDs","Checked per pass"],recovery)
    table(["Run","Pages/owner","Load pages","Retired ≥","Min per owner ≥","Recovered pages",
           "Open s","Reopen writes B"],storage)
    table(["Run","Pass","Workers","Scan s","Total s","Keys/s","Read commands","Read bytes"],traffic)
    return evidence


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
