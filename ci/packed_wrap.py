# SPDX-License-Identifier: BUSL-1.1
"""Reconcile wrapped four-owner logs with the submitted stream and device counters."""
import argparse
import gzip
import json
from pathlib import Path
import subprocess

from compact_report import table
from desktop_path import ROOT
from durable_report import check
from packed_capacity import PAGE, audit as audit_control, check_run, plan, schedule
from capacity_plan import trigger
from settle_cleaning import HOLD_NS, check_sample, idle
from stream_check import fields

ARCHIVE = ROOT/"docs/results/packed-wrap"
CONTROL = ROOT/"docs/results/packed-work"
FULL_PAGES = 263168
ROTATION = 512


def replay_windows(span,retired,data,wraps):
    """Account for at most two skipped pages on every trip past the end."""
    sizes = set()
    # The head has crossed either the same number of ends as the tail
    # (contiguous data) or one fewer (two physical read ranges).
    for laps in (wraps-1,wraps):
        for released in range(2*laps+1):
            head = retired+released-laps*span
            if not 0<=head<span:
                continue
            if laps==wraps:
                if head+data<span:
                    sizes.add((data+31)//32)
                continue
            for gap in range(3):
                left = span-head-gap
                right = data-left
                if left>0 and 0<=right<=head and (not gap or right>gap):
                    sizes.add((left+31)//32+(right+31)//32)
    return sizes


def audit(row,expected,log,*,pilot=False):
    pages = 6144 if pilot else FULL_PAGES
    check_run(row,expected,log,pages,pilot=pilot)
    check_settlement(row,expected)
    return wrapped(row,expected,pages,full_pass=not pilot)


def check_settlement(row,expected):
    q = row["settlement"]
    for phase in ("stop","quiet","confirmed"):
        check_sample(q[phase])
    check(q["quiet"]==q["confirmed"] and idle(q["quiet"],row["keys"])
          and q["elapsed_ns"]>=HOLD_NS and len(row["cleaning"])==4,"unstable finish")
    for i,(keys,*_) in enumerate(expected):
        old = row["loaded"][i]
        stop,last = q["stop"][i],q["quiet"][i]
        check(all(old[k]==last[k] for k in old if k!="probe_reads") and stop["keys"]==keys
              and all(stop[k]<=last[k] for k in ("pages_written","commit_generations","ring_wraps",
                      "ring_async_commits","ring_retired_pages","ring_relocated_pages")),
              "inconsistent cleaning snapshots")


def wrapped(row,expected,pages,*,full_pass,shrunk=(0,0,0,0)):
    span = pages-ROTATION-2
    threshold = trigger(pages-ROTATION,95)
    opened = row["open_io"]
    rows = []
    for i,(_,groups,packed,sets,large) in enumerate(expected):
        old,r,c = (row[k][i] for k in ("loaded","replay","cleaning"))
        last = row["settlement"]["quiet"][i]
        clean,retired,moved = (last[k] for k in ("ring_async_commits","ring_retired_pages",
                                                 "ring_relocated_pages"))
        saved,extents = c["ring_packed_pages_saved"],c["ring_async_extents"]
        check(0<clean==c["ring_async_commits"] and clean<=retired<=12*clean
              and 0<extents<=moved<=3*extents and 0<saved<=retired-moved
              and 0<=shrunk[i]<=saved and extents+saved-shrunk[i]<=4*clean
              and 0<c["ring_min_free_pages"]<=span-threshold and not c["ring_limit_hits"],
              "impossible retirement or relocation")
        # Each generation writes one descriptor. The two guard pages and
        # unused tail padding do not count towards the data cursor.
        data,epoch = r["pages"],old["commit_generations"]
        walked = old["pages_written"]-epoch-2
        foreground = epoch-1-groups-clean
        appended = walked-packed-moved
        wraps = last["ring_wraps"]
        check((sets+7)//8<=foreground<=sets and foreground+2*large<=appended<=sets+2*large
              and walked==retired+data and packed<threshold and 0<data<threshold
              and wraps>0 and walked//span<=wraps<=walked//(span-2)
              and (not full_pass or retired>=span),
              "wrong publication, occupancy or wrap count")
        check(r["windows"] in replay_windows(span,retired,data,wraps),"wrong split replay coverage")
        # Retiring the old copy can remove a full-key probe on replay.
        probes = opened["num_read_ops"][i]-r["windows"]-24
        extra = opened["bytes_read"][i]-PAGE*(data+528)
        check(probes>=0 and PAGE*probes<=extra<=3*PAGE*probes
              and extra%PAGE==0,"unbalanced replay traffic")
        rows.append([i,packed,appended,foreground,clean,retired,moved,saved,data,wraps,r["windows"]])
    return rows


def traffic(name,row,expected):
    preloaded = sum(groups+packed+3 for _,groups,packed,_,_ in expected)
    pages = sum(row["load_io"]["bytes_written"])//PAGE-preloaded
    clean = sum(o["ring_async_commits"] for o in row.get("cleaning",[]))
    moved = sum(o["ring_relocated_pages"] for o in row["loaded"])
    commits = sum(o["commit_generations"]-1-e[1] for o,e in zip(row["loaded"],expected,strict=True))
    values = sum(int(width)*h["sets"] for width,h in row["verified"]["widths"].items())
    return [name,values,pages-commits-moved,commits-clean,moved,clean,PAGE*pages,
            f"{pages*PAGE/values:.2f}×"]


def boundaries(expected,ledger,upper,windows,pages=FULL_PAGES):
    """Find conservative cuts without assigning a timestamp to a cleaner turn."""
    check(len(upper)==len(windows)==60 and all(len(w)==4 and min(w)>=0 for w in upper),
          "bad arrival counts")
    total = [sets+2*large for _,_,_,sets,large in expected]
    check(list(map(sum,zip(*upper)))==total,"wrong routed page totals")
    saved = [n-line[2] for n,line in zip(total,ledger,strict=True)]
    check(min(saved)>=0,"too many foreground pages")
    used = [e[2] for e in expected]
    early = late = None
    for sec,(row,w) in enumerate(zip(upper,windows,strict=True),1):
        used = [a+b for a,b in zip(used,row,strict=True)]
        check(w["second"]==sec and w["sets"]<=sum(row)<=3*w["sets"] and w["backlog"]>=0,
              "wrong per-second schedule")
        if max(used)<trigger(pages-ROTATION,95) and not w["backlog"]:
            early = sec
        # Charge every batching saving for the minute to this prefix.
        # Even if every pending request is a three-page SET on this
        # owner, its published data alone has exceeded the initial span.
        if late is None and all(n-s-3*w["backlog"]>pages-ROTATION-2 for n,s in zip(used,saved,strict=True)):
            late = sec
    check(early and late and early<late<60,"missing pre-cleaning or post-reuse observations")
    return early,late


def pressure(counter,path,expected,ledger):
    upper = [list(map(int,line.split())) for line in
             subprocess.check_output([counter,"--window-pages"],text=True).splitlines()]
    with gzip.open(path,"rt",encoding="ascii") as f:
        next(f)
        next(f)
        windows = [fields(next(f).split()[1:]) for _ in range(60)]
    early,late = boundaries(expected,ledger,upper,windows)
    rows = []
    for name,start,end in (("Before cleaning",0,early),("Transition",early,late),("After reuse",late,60)):
        band = windows[start:end]
        gets,miss,own = [sum(w[k] for w in band) for k in ("gets","late","own_late")]
        rows.append([name,f"{start+1}–{end}",gets,gets//100,miss,own,max(w["backlog"] for w in band),
                     f'{max(w["p99_ns"] for w in band)/1e6:.3f}'])
    table(["Wrap run","Arrival seconds","GETs","Allowed late","Late","Late without prior wait",
           "Peak end backlog","Worst second p99 ms"],rows)
    return upper,windows


def report(counter,folder=None):
    results,io = [],[]
    for name in ("Pilot","Control","Wrap"):
        pilot = name=="Pilot"
        if name!="Wrap":
            expected = plan(counter,pilot=pilot)
        path = (folder or (CONTROL if name=="Control" else ARCHIVE))/name.lower()
        row = json.loads(path.with_suffix(".json").read_text())
        log = schedule(path.with_suffix(".txt.gz"))
        v = row["verified"]
        if pilot:
            builds = row["binaries"]
        check(row["binaries"]==builds,"different client or server")
        if name=="Control":
            audit_control(row,expected,log)
            control = v
        else:
            ledger = audit(row,expected,log,pilot=pilot)
        d = v["deadlines"]
        results.append([name,v["checked"],d["gets"],v["commands"]-d["gets"],d["late"],
                        f'{v["get_p99_ns"]/1e6:.3f}',f'{row["ready_ns"]/1e9:.3f}',
                        f'{row["verify_ns"]/1e9:.2f}'])
        io.append(traffic(name,row,expected))
    check(v["digest"]==control["digest"] and v["history"]==control["history"],
          "different version histories")
    table(["Run","Verified keys","GETs","SETs","Late GETs","GET p99 ms","Ready s","Scan s"],results)
    table(["Run","SET value bytes","SET pages","SET descriptors","Copied pages","Cleaning descriptors",
           "Controller bytes","Bytes/value byte"],io)
    table(["Owner","Preload","SET pages","SET commits","Clean commits","Retired","Copied",
           "Saved","Final","Wraps","Replay windows"],ledger)
    series = pressure(counter,path.with_suffix(".txt.gz"),expected,ledger)
    return row,expected,log,ledger,series


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counter",help="path to packed_pages")
    parser.add_argument("--folder",type=Path,help="directory with pilot, control and wrap reports and streams")
    args = parser.parse_args()
    report(args.counter,args.folder)
