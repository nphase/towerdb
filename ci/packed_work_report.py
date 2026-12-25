# SPDX-License-Identifier: BUSL-1.1
"""Compare target work across the same four million keys, schedule and restart."""
import argparse
import gzip
import json
from pathlib import Path

from compact_report import table
from desktop_path import ROOT
from durable_report import check
from packed_capacity import audit, plan, schedule
from packed_timing import ms, read
from packed_work import details, KINDS
import packed_progress

CASES = ("first","io","control","repeat")
ARCHIVE = ROOT/"docs/results/packed-work"


def report(counter,folder=ARCHIVE):
    runs = {}
    clients,activity,observation,longest,coverage = [],[],[],[],[]
    shared = []
    linux = []
    counts = {}
    for name in CASES:
        if name=="control":
            row = json.loads((folder/"control.json").read_text())
            audit(row,plan(counter),schedule(folder/"control.txt.gz"))
            check(not any(k in row for k in ("trace","transport","advanced","poll_group","target_work")),
                  "instrumented control")
        else:
            runs[name] = read(folder/name,counter)
            row,t,*_ = runs[name]
            work = t["work"]
            version = work["header"][0]
            check(version==(1 if name=="first" else 2),"different target recorder")
            with gzip.open(folder/(name+".txt.gz"),"rt") as stream:
                watch = json.loads(next(l[6:] for l in stream if l.startswith("WATCH ")))
            obs = watch["observer"]
            check(watch["threshold_ns"]==packed_progress.GAP and obs["first"]<=0 and
                  obs["last"]>=t["last_ns"],"incomplete guest observer")
            previous = obs["first"]
            for a,b in obs["gaps"]:
                check(previous<=a<=b-packed_progress.GAP and b<=obs["last"],"invalid observer gap")
                previous = b
            record = json.loads((folder/(name+".gaps.json")).read_text())
            packed_progress.activity(t,record)
            wall,wait,slow,peak = details(row,t,obs["gaps"],record["commands"])
            if version==2:
                linux.append([name,*(slow[k] for k in ("retained","io_read",128,512,8192,"probe","io_write","fsync"))])
            counts[name] = work["replay"]
            between = sum(w["between"] for w in t["transport"]["windows"])
            coverage.append([name,*t["target_calls"],sum(o["groups"] for o in t["by_owner"]),
                             len(t["transport"]["waits"]),ms(between),ms(sum(wait.values()))])
            for key in KINDS:
                if version==1 and key in ("io_read","io_write","fsync"):
                    continue
                activity.append([name,key,ms(wall[key]),ms(wait[key]),slow[key]])
            observation.append([name,slow["count"],ms(slow["duration"]),slow["low"],slow["guest"],
                                slow["host"],slow["host_only"],ms(slow["host_ns"])])
            shared.append([name,slow["shared"],slow["confirmed"],
                           slow["confirmed_reads"] if version==2 else "—",ms(slow["certain_ns"])])
            longest.append([name,*([peak[0],ms(peak[1]),ms(peak[2]),peak[3],peak[4],ms(peak[5])]
                                    if peak else ["—"]*6)])
        first = runs["first"][0]
        v = row["verified"]
        check(row["keys"]==4194304 and not row.get("advanced") and
              row["binaries"]["towerd"]==first["binaries"]["towerd"] and
              all(v[k]==first["verified"][k] for k in ("digest","history","commands")),
              "different population, request history or recovery build")
        clients.append([name,ms(v["get_p99_ns"]),ms(v["timing"]["rtt_p99_ns"]),
                        ms(v["widths"]["8192"]["p99_ns"]),ms(v["deadlines"]["set_p99_ns"]),
                        v["late_gets"],v["deadlines"]["missed_seconds"],ms(row["ready_ns"]),v["checked"]])
    check(runs["io"][0]["binaries"]==runs["repeat"][0]["binaries"] and
          all(runs["first"][0]["binaries"][k]==runs["io"][0]["binaries"][k]
              for k in ("latency_packed","towerd_packed")) and
          len({r[0]["trace"]["client"] for r in runs.values()})==len(runs),
          "mismatched builds or reused client data")
    table(["Run","GET p99 ms","Reply p99 ms","8 KiB p99 ms","SET p99 ms","Late GETs",
           "Seconds missed","Ready ms","Verified"],clients)
    table(["Run","Reads","Writes","Flushes","Timed commits","GET overlaps","Between ms","Covered ms"],coverage)
    table(["Run","Step","Wall ms","GET wait ms","Spans ≥5 ms"],activity)
    table(["Run","Calls retained","Long reads","128 B GET","512 B GET","8 KiB GET","Other reads",
           "Long writes","Long flushes"],linux)
    table(["Run","Spans","ms","Low CPU","Guest","Host","Host only","Host span ms"],observation)
    table(["Run","Longest step","ms","CPU bound ms","Guest marks","Host marks","Host span ms"],longest)
    table(["Run","Observer gap","Host active without guest echo","Of those in read submission",
           "Host span ms"],shared)
    table(["Removed",*(name+" late" for name in runs),*(name+" ≥47.186 ms" for name in runs)],
          [[k,*(counts[n][metric].get(k,"—") for metric in ("late","tail") for n in runs)]
           for k in ("none","io_read","io_write","fsync","submit","submission","send","other","poll","both")])
    return runs


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="path to packed_pages")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
