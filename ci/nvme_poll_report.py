# SPDX-License-Identifier: BUSL-1.1
"""Validate controlled storage and reactor pauses from the stock Linux SPDK target."""
import argparse
import json
from pathlib import Path
import sys

from compact_report import check, table
from desktop_path import ROOT

sys.path.insert(0,str(ROOT/"tools"))
from nvme_poll import HALVES, SLOW, difference

ARCHIVE = ROOT/"docs/results/nvme-poll"


def calibration(rows,binary):
    check(len(rows)==3,"incomplete calibration")
    out = []
    for i,r in enumerate(rows):
        group = i==2
        n,owner = r["owners"],r["owner"]
        check(n==(4 if group else 1) and type(owner) is int and 0<=owner<n and r["seastar"] is (i==1) and
              len(bytes.fromhex(r["binary"]))==32 and (i==1 or r["binary"]==binary) and len(r["trials"])==4 and
              len(r["images"])==4 and all(len(bytes.fromhex(h))==32 for h in r["images"]) and
              r["cold_writes"]==[0]*4,"calibration runtime or recovery")
        previous = None
        for j,x in enumerate(r["trials"]):
            before,end = x["before"],x["end"]
            d = difference(before,end)
            age,post = x["age"],x["post_ns"]
            hold = j in (1,2)
            check((not previous or before==previous) and x["hold"] is hold and
                  x["ops"]==[int(k==owner) for k in range(4)] and d["commands"]==d["slow"]==1 and
                  (age>=SLOW if group else age is None) and
                  (post>=25_000_000 if hold else post==0) and (age or 0)+post<=d["total_ns"] and
                  d["checks"]>0,"incorrect pause or target traffic")
            previous = end
            majority = next((label for k,label in zip(HALVES,("Submit","Outside","Earlier","Final"),strict=True)
                             if d[k]),"–")
            out.append([("Native","Seastar","Group")[i],"Both" if hold else "Target",d["checks"],
                        f'{post/1e6:.3f}',f'{d["total_ns"]/1e6:.3f}',majority,f'{d["handoff_ns"]/1e3:.1f}'])
    return out


def report(path=ARCHIVE/"cal.jsonl"):
    rows = [json.loads(l) for l in path.read_text().splitlines()]
    check(len(rows)==3,"missing runtime")
    checks = calibration(rows,rows[0]["binary"])
    table(["Owner","Paused","Polls","Held after I/O ms","Command ms","Majority","Handoff µs"],checks)
    return checks


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("path",type=Path,nargs="?",default=ARCHIVE/"cal.jsonl")
    report(cli.parse_args().path)
