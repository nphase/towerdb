# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the socket call comparison with every acknowledged value and cold scan."""
from collections import Counter
import argparse
import json
from pathlib import Path

from compact_report import table
from desktop_path import ROOT
from durable_report import check
from packed_capacity import audit, plan, schedule
from packed_timing import read, ms
import packed_path as path
import packed_progress

CASES = ("sample","watch","control","repeat")
ARCHIVE = ROOT/"docs/results/packed-path"


def worst_slot(t,polls):
    """Replay the exact queue ending at the observed maximum, including SETs."""
    samples = {j:(tx,rx) for j,tx,rx in t["transport"]["samples"]}
    previous = Counter()
    sums = Counter()
    for j,prior,c,x,commands in t["chain"]:
        due,_,finish,_,op,_ = c
        own = finish-max(due,prior)
        cuts = dict(none=0,between=0,poll=0,all=0)
        if op==1:
            tx,rx = samples[j]
            costs = path.split(x[29],commands[0],tx,rx)
            cuts.update(between=costs[3],all=sum(costs))
            if polls:
                cuts["poll"] = polls.cover(tx[4],rx[3])[2]
        for name,cut in cuts.items():
            previous[name] = max(previous[name],due)+own-cut
            sums[name] += cut
        check(previous["none"]==finish and
              due<=previous["all"]<=previous["between"]<=previous["poll"]<=finish,
              "inconsistent longest queue replay")
    return [len(t["chain"]),ms(finish-due),ms(own),ms(sums["between"]),
            ms(previous["poll"]-due) if polls else "—",ms(previous["between"]-due),ms(previous["all"]-due)]


def report(counter,folder=ARCHIVE):
    runs = {}
    details = {}
    summary,reads,long_wait,active,overlap = [],[],[],[],[]
    worst,drain = [],[]
    for name in CASES:
        if name=="control":
            r = json.loads((folder/"control.json").read_text())
            audit(r,plan(counter),schedule(folder/"control.txt.gz"))
            check(not any(k in r for k in ("trace","transport","advanced","poll_group")),
                  "not a control")
        else:
            runs[name] = read(folder/name,counter)
            r,t,*_ = runs[name]
            p = t["transport"]
            sums,long,polls = path.validate(r,t)
            details[name] = sums
            worst.append([name,*worst_slot(t,polls)])
            check(bool(polls)==(name!="sample"),"different clock mode")
            reads.append([name,sum(p["counts"]),sums["reads"],sums["tx_split"],sums["rx_split"],
                          sums["early_rx"],ms(sums["total"]),ms(sums["send_after_submit"])])
            long_wait.append([name,long["long"],long["floor"],long["between_slow"],long["dispatch_slow"],
                              ms(sum(long[k] for k in path.PARTS)),ms(long["between"]),
                              ms(long["both"]) if polls else "—",long["covered"] if polls else "—"])
            if polls:
                start,end = t["origin"],t["origin"]+t["last_ns"]
                spans = Counter()
                for a,b,cpu,inside in polls.spans:
                    elapsed = min(end,b)-max(start,a)
                    if elapsed>0:
                        spans[inside] += 1
                        spans[inside,"ns"] += elapsed
                active.append([name,polls.header[2],polls.header[3],spans[0],ms(spans[0,"ns"]),
                               spans[1],ms(spans[1,"ns"])])
                overlap.append([name,*(ms(sums[k]) for k in ("between","away","checking","uncovered","low_cpu")),
                                f'{100*sums["both"]/sums["between"]:.2f}%' if sums["between"] else "—"])
        v = r["verified"]
        first = runs["sample"][0]
        check(r["keys"]==4194304 and not r.get("advanced") and r["binaries"]["towerd"]==first["binaries"]["towerd"]
              and all(v[k]==first["verified"][k] for k in ("digest","history","commands")),
              "different population, versions or recovery binary")
        summary.append([name,ms(v["get_p99_ns"]),ms(v["get_p999_ns"]),ms(v["timing"]["rtt_p99_ns"]),
                        v["late_gets"],v["no_prior_wait"]["late_lower"],v["widths"]["8192"]["late"],
                        v["deadlines"]["missed_seconds"],ms(r["ready_ns"]),v["checked"]])
        d = v["deadlines"]
        drain.append([name,*(ms(v["widths"][width]["p99_ns"]) for width in ("128","512","8192")),
                      ms(d["set_p99_ns"]),d["final_backlog"],f'{d["drain_ns"]/1e3:,.3f}',
                      sum(r["load_io"]["bytes_written"]),sum(r["final_io"]["bytes_written"])])
    check(runs["watch"][0]["binaries"]==runs["repeat"][0]["binaries"] and
          len({r[0]["trace"]["client"] for r in runs.values()})==len(runs),
          "unmatched builds or duplicate runs")
    table(["Run","GET p99 ms","p99.9 ms","Reply p99 ms","Late","Late without prior wait",
           "8 KiB late","Seconds missed","Ready ms","Verified"],summary)
    table(["Run","128 B ms","512 B ms","8 KiB ms","SET ms","Backlog","Drain µs",
           "Bytes written","Restart writes B"],drain)
    table(["Run","Reads joined","Timed GETs","Split sends","Split receives","Receive returned first",
           "Issue to target ms","Pending after submission ms"],reads)
    table(["Stage",*runs],[[k,*(ms(s[k]) for s in details.values())] for k in path.PARTS])
    table(["Stage",*runs],[[k,*(s[k+"_cross"] for s in details.values())] for k in path.PARTS])
    table(["Run","At least 5 ms","At least 47.186 ms","Between ≥5 ms","Dispatch ≥5 ms",
           "Total ms","Between ms","In long steps ms","Overlap ≥5 ms"],long_wait)
    table(["Run","Poll calls","Events","Outside steps","Outside ms","Inside steps","Inside ms"],active)
    table(["Run","Between ms","Outside ms","Inside ms","Uncovered ms","Low CPU subset ms",
           "Covered"],overlap)
    table(["Removed",*(name+" late" for name in runs),*(name+" ≥47.186 ms" for name in runs)],
          [[k,*(r[1]["transport"][metric].get(k,"—") for metric in ("late","tail")
                 for r in runs.values())] for k in path.ARMS+path.POLL_CUTS])
    packed_progress.compare(runs,folder)
    table(["Run","Commands","Worst GET ms","Own ms","Between ms in queue",
           "Remove poll overlap","Remove between","Remove issue to entry"],worst)
    return runs


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counter",help="path to packed_pages")
    parser.add_argument("--folder",type=Path,default=ARCHIVE)
    args = parser.parse_args()
    report(args.counter,args.folder)
