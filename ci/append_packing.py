# SPDX-License-Identifier: BUSL-1.1
"""Compare spill avoidance at equal capacity and with less spare space."""
import argparse
import gzip
import json
from pathlib import Path

from compact_report import table
from desktop_path import ROOT
from durable_report import check
from packed_capacity import PAGE, check_run, plan, schedule, unwrapped
from packed_wrap import check_settlement, wrapped
from capacity_plan import trigger
from stream_check import fields

ARCHIVE = ROOT/"docs/results/append-packing"
PILOTS = ("small-pilot","packed-pilot","control-pilot")
TRIALS = ("control","packed","packed-repeat","control-repeat","small","expanded")


def audit(row,expected,log,name,*,shrunk=(0,0,0,0),spare=None):
    mode = name.split("-")[0]
    pilot = name in PILOTS
    check(pilot or name in TRIALS or name=="sparse","unknown trial")
    pages = (4608 if pilot else 171008) if mode=="small" else (6656 if pilot else 263168)
    if mode=="sparse":
        pages = 375808
    population = mode if mode in ("expanded","sparse") else None
    gap_seconds = None
    if spare is not None:
        from spare_clock import geometry
        check(mode=="small","unexpected layout for spare capacity comparison")
        pages,gap_seconds = geometry(spare,pilot)
    check_run(row,expected,log,pages,pilot=pilot,population=population,gap_seconds=gap_seconds)
    check_settlement(row,expected)
    a = row["append"]
    check(a["trial"]==mode and a["enabled"]==int(mode!="control") and a["reopened"]==0
          and len(a["preload"])==4,"incorrect append mode")
    for i,(_,groups,packed,_,_) in enumerate(expected):
        m = a["preload"][i]
        # One submission combines at most four contiguous extents. Each
        # extent occupies one to three pages. The preload cannot wrap.
        check(m["commits"]==groups and m["pages"]==packed<trigger(pages-512,95)
              and groups<=m["commands"]<=m["extents"]<=4*m["commands"]
              and m["extents"]<=packed<=3*m["extents"],"load differs from the page model")
    if mode in ("packed","sparse"):
        unwrapped(row,expected,pages)
        check(all(o["ring_data_pages"]<trigger(pages-512,95) for o in row["loaded"])
              and not any(x for c in row["cleaning"] for x in c.values())
              and not any(o["ring_async_commits"] for o in row["settlement"]["quiet"]),
              "unexpected cleaning on larger packed run")
    else:
        wrapped(row,expected,pages,full_pass=False,shrunk=shrunk)
    return summary(row,expected)


def summary(row,expected):
    v = row["verified"]
    moved = sum(o["ring_relocated_pages"] for o in row["loaded"])
    retired = sum(o["ring_retired_pages"] for o in row["loaded"])
    clean = sum(c["ring_async_commits"] for c in row["cleaning"])
    initial = sum(p[2] for p in expected)
    preload = initial+sum(e[1] for e in expected)+12
    written = sum(row["load_io"]["bytes_written"])//PAGE-preload
    foreground = written-clean-moved
    values = sum(int(n)*h["sets"] for n,h in v["widths"].items())
    check(foreground>0 and (not clean or retired>moved),"inconsistent published pages")
    return dict(initial=initial,preload=preload,foreground=foreground,clean=clean,moved=moved,
                retired=retired,written=written,values=values,clocks=v["preload"]["elapsed_ns"],
                data=sum(r["pages"] for r in row["replay"]),
                wraps=sum(o["ring_wraps"] for o in row["loaded"]),
                commands=sum(m["commands"] for m in row["append"]["preload"]),
                extents=sum(m["extents"] for m in row["append"]["preload"]))


def report(counter,folder=ARCHIVE,*,pilots_only=False,sparse_only=False):
    runs = {}
    builds = None
    histories = {}
    planned = {}
    names = ("sparse",) if sparse_only else PILOTS if pilots_only else PILOTS+TRIALS
    for name in names:
        pilot = name in PILOTS
        packed = not name.startswith("control")
        population = name if name in ("expanded","sparse") else None
        key = (pilot,packed,population)
        if key not in planned:
            planned[key] = plan(counter,pilot,pack_appends=packed,population=population)
        expected = planned[key]
        row = json.loads((folder/(name+".json")).read_text())
        log = schedule(folder/(name+".txt.gz"))
        metrics = audit(row,expected,log,name)
        if builds is None:
            builds = row["binaries"]
        v = row["verified"]
        history = (v["digest"],v["history"],metrics["values"])
        # The expanded client has a larger ACK map limit. Its storage
        # executable must still match every other member of the series.
        check(row["binaries"]["towerd"]==builds["towerd"] and (population is not None or row["binaries"]==builds)
              and histories.setdefault(row["keys"],history)==history,
              "different executable or acknowledged versions")
        runs[name] = row,expected,log,metrics
    loads,traffic,deadlines,finish = [],[],[],[]
    for name in names:
        row,_,_,m = runs[name]
        if name in PILOTS and not pilots_only:
            continue
        v = row["verified"]
        loads.append([name,row["pages"],m["initial"],m["extents"],m["commands"],m["preload"]*PAGE,
                      f'{m["clocks"]/1e9:.2f}',m["data"],f'{row["ready_ns"]/1e9:.2f}',v["checked"]])
        traffic.append([name,m["values"],m["wraps"],m["retired"],m["moved"],m["clean"],m["foreground"],
                        m["written"]*PAGE,f'{m["written"]*PAGE/m["values"]:.2f}×'])
        deadlines.append([name,v["deadlines"]["gets"],v["commands"]-v["deadlines"]["gets"],
                          v["late_gets"],v["no_prior_wait"]["late_lower"],v["deadlines"]["missed_seconds"],
                          f'{v["get_p99_ns"]/1e6:.3f}',f'{v["widths"]["8192"]["p99_ns"]/1e6:.3f}',
                          f'{v["get_p999_ns"]/1e6:.3f}',
                          f'{v["deadlines"]["set_p99_ns"]/1e6:.3f}'])
        q = row["settlement"]
        finish.append([name,v["deadlines"]["final_backlog"],sum(o["ring_cleanup_pending"] for o in q["stop"]),
                       *(sum(b[k]-a[k] for a,b in zip(q["stop"],q["quiet"],strict=True))
                         for k in ("ring_async_commits","ring_relocated_pages","pages_written")),
                       f'{q["elapsed_ns"]/1e9:.3f}',f'{row["verify_ns"]/1e9:.2f}'])
    table(["Run","Pages/owner","Load pages","Extents","Load I/Os","Load bytes","Load s",
           "Replay pages","Ready s","Verified"],loads)
    table(["Run","Value bytes","Wraps","Retired","Copied","Cleaning commits","Foreground pages","Update bytes",
           "Bytes/value byte"],traffic)
    table(["Run","GETs","SETs","Late GETs","Late without prior wait","Missed seconds",
           "GET p99 ms","8 KiB p99 ms","GET p99.9 ms","SET p99 ms"],deadlines)
    table(["Run","End backlog","Owners cleaning","Later commits","Later copies","Later writes",
           "Idle check s","Verify s"],finish)
    if sparse_only:
        # The stream verifier has already matched each pair to the
        # schedule. Count how far the updates reach past the dense limit.
        row = runs["sparse"][0]
        v = row["verified"]
        changed = above = 0
        highest = -1
        windows = []
        with gzip.open(folder/"sparse.txt.gz","rt",encoding="ascii") as source:
            for line in source:
                if line.startswith("WINDOW "):
                    windows.append(fields(line.split()[1:]))
                if line.startswith("CHANGES "):
                    for key in map(int,line.split()[2::2]):
                        changed += 1
                        above += key >= 8388608
                        highest = key
        h = v["history"]
        check(changed==h["changed_keys"] and above>0 and highest<row["keys"],"missing large ID updates")
        table(["Scheduled commands","Ledger bytes","Distinct updates","IDs ≥ 8,388,608","Highest changed ID",
               "GETs of updated keys"],[[v["commands"],16*v["commands"],changed,above,highest,h["updated_gets"]]])
        check(len(windows)==60 and sum(w["late"] for w in windows)==v["late_gets"]
              and sum(w["own_late"] for w in windows)==v["no_prior_wait"]["late_lower"],
              "missing deadline counters")
        start = max(range(len(windows)-3),key=lambda i:sum(w["late"] for w in windows[i:i+4]))
        table(["Second","GETs","Late","Late without prior wait","End backlog","GET p99 ms","Reply p99 ms"],
              [[w["second"],w["gets"],w["late"],w["own_late"],w["backlog"],
                f'{w["p99_ns"]/1e6:.3f}',f'{w["rtt_p99_ns"]/1e6:.3f}'] for w in windows[start:start+4]])
    return runs


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counter",help="path to packed_pages")
    parser.add_argument("--folder",type=Path,default=ARCHIVE)
    subset = parser.add_mutually_exclusive_group()
    subset.add_argument("--pilots-only",action="store_true")
    subset.add_argument("--sparse-only",action="store_true")
    args = parser.parse_args()
    report(args.counter,args.folder,pilots_only=args.pilots_only,sparse_only=args.sparse_only)
