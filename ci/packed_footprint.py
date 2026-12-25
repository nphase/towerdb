# SPDX-License-Identifier: BUSL-1.1
"""Size a fresh, equally provisioned circular-log set for the 256-byte ID workload."""
import argparse
import json
from pathlib import Path
import subprocess

from compact_report import table
from desktop_path import ROOT
from durable_report import check
from packed_capacity import PAGE
from capacity_plan import LIMIT, MASK, parent_bytes, slot_bytes, slot_count, tag_bits, trigger

ARCHIVE = ROOT/"docs/results/append-packing/footprint.json"


def measure(counter,first,count,owners,threads,*,reference=False):
    args = [counter,str(first),str(count),str(owners),str(threads)]
    if reference:
        args.append("--reference")
    row = json.loads(subprocess.check_output(args))
    check((row["first"],row["count"],len(row["owners"]))==(first,count,owners),"wrong range")
    validate(row)
    return row


def validate(row):
    start,count,owners = row["first"],row["count"],row["owners"]
    check(0<=start and 0<count<=LIMIT-start and 1<=len(owners)<=64
          and row["id_sum"]==((count*(2*start+count-1)//2)&MASK) and 0<=row["hash_sum"]<=MASK,
          "incomplete ID range")
    # Eight IDs are sampled at the beginning of each 524,288-ID stripe.
    samples = min(count,8192)
    if count>8192:
        end = count-4096
        samples += ((end-1)//524288)*8 + min(8,(end-1)%524288+1)-8
    check(row["samples"]==samples,"incomplete routing comparison")
    for o in owners:
        keys,groups,medium,large = (o[k] for k in ("keys","groups","medium","large"))
        check(all(type(n) is int and n>=0 for n in (keys,groups,medium,large))
              and medium+large<=keys and (keys+31)//32<=groups<=min(keys,keys//7+8),
              "invalid batch counts")
        payload = (keys-medium-large)*128+medium*512+large*8192
        for mode in ("ordinary","packed"):
            counts = o[mode]
            pages,extents,commands = (counts[k] for k in ("pages","extents","commands"))
            check(all(type(n) is int and n>=0 for n in (pages,extents,commands))
                  and groups<=commands<=extents<=min(4*commands,keys)
                  and extents+2*large<=pages<=keys+2*large and pages<=3*extents
                  and pages*PAGE>=keys*276+payload,"inconsistent packing")
        check(o["packed"]["pages"]==o["packed"]["extents"]+2*large
              and o["packed"]["pages"]<=o["ordinary"]["pages"],"avoidable spill")
    # Every aligned 128-key block contains one large and 15 medium values.
    check(sum(o["keys"] for o in owners)==count,"routing count")
    if start%128==0 and count%128==0:
        check(sum(o["large"] for o in owners)==count//128 and
              sum(o["medium"] for o in owners)==15*count//128,"width counts")


def compare_live(row,shape):
    check(shape["first"]==0 and shape["count"]==row["keys"],"mismatched population")
    mode = "packed" if row["append"]["enabled"] else "ordinary"
    for stored,m,owner in zip(row["loaded"],row["append"]["preload"],shape["owners"],strict=True):
        check(stored["keys"]==owner["keys"] and m==dict(owner[mode],commits=owner["groups"]),
              "preload differs from the independent route scan")


def required(data,pct):
    # Strictly below automatic cleaning, even on the fullest owner. Also
    # leave the foreground reserve and a conservative 32 three-page records
    # for the final batch's admission test, before any packing credit.
    lo,hi = max(32,data+2+5+10+32*3), (1<<33)+1
    check(lo<=hi and trigger(hi,pct)>data,"owner exceeds word index range")
    while lo<hi:
        mid = (lo+hi)//2
        if trigger(mid,pct)>data:
            hi = mid
        else:
            lo = mid+1
    return lo


def report(path=ARCHIVE):
    row = json.loads(path.read_text())
    validate(row)
    owners = row["owners"]
    check((row["first"],row["count"],len(owners))==(0,LIMIT,64),"incomplete sizing run")
    peak = max(o["keys"] for o in owners)
    slots = slot_count(peak,word=True)
    regions = (slots+255)//256
    arrays = 64*(slot_bytes(peak,word=True)+regions*8+parent_bytes(regions))
    table(["Owners","Peak owner","Keys on peak","Slots/owner","Index and expiry bytes","GiB"],
          [[64,next(i for i,o in enumerate(owners) if o["keys"]==peak),peak,slots,arrays,f"{arrays/2**30:.2f}"]])
    groups = sum(o["groups"] for o in owners)
    rows = []
    for mode in ("ordinary","packed"):
        data = sum(o[mode]["pages"] for o in owners)
        busiest = max(range(64),key=lambda i:owners[i][mode]["pages"])
        high = owners[busiest][mode]["pages"]
        commands = sum(o[mode]["commands"] for o in owners)
        rows.append([mode,groups,data,commands,busiest,high,f"{data*PAGE/1e12:.3f}",
                     *(f"{64*(required(high,pct)+512)*PAGE/1e12:.3f}" for pct in (95,75)),
                     tag_bits(required(high,95),word=True)])
    table(["Layout","Batches","Data pages","Load I/Os","Peak owner","Peak pages","Data TB",
           "Set TB at 95%","Set TB at 75%","Tag bits at 95%"],rows)
    return row


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path",nargs="?",type=Path,default=ARCHIVE)
    report(parser.parse_args().path)
