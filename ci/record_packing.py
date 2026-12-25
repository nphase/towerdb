# SPDX-License-Identifier: BUSL-1.1
"""Check partial survivor packing against identical mixed workloads and cross-runtime recovery."""
import argparse
import gzip
import json
from pathlib import Path
import subprocess

from append_packing import audit as check_packed
from compact_report import table
from desktop_path import ROOT
from durable_report import check
from packed_capacity import PAGE, plan, schedule
from packed_wrap import boundaries, wrapped
from pulse_report import THRESHOLD, classify, overlaps
from stream_check import fields

ARCHIVE = ROOT/"docs/results/record-packing"
PILOTS = ("groups-pilot","records-pilot")
FULL = ("groups","records","records-repeat","groups-repeat")


def runtimes(data):
    builds = data["binaries"]
    check(set(builds)=={"towerd","towerd_seastar"} and all(len(bytes.fromhex(s))==32 for s in builds.values()),
          "runtime builds")
    out = []
    order = (("native",False),("native",True),("seastar",True),("seastar",False))
    check(len(data["runs"])==len(order),"missing runtime")
    for r,(writer,split) in zip(data["runs"],order,strict=True):
        a,b,c = (r[k] for k in ("initial","first","final"))
        check(r["writer"]==writer and r["reader"]==("native" if writer=="seastar" else "seastar")
              and r["records"] is split and r["checked"]==1024 and r["reopen"]==[0]*4
              and len(bytes.fromhex(r["image"]))==32,"failed runtime recovery")
        for sample in (a,b,c):
            check(not sample["storage_refusals"] and not sample["key_limit_refusals"] and
                  sample["pages_written"]==sample["commit_generations"]+sample["checkpoint_retired_pages"]
                  +sample["checkpoint_active_pages"]-sample["ring_gap_pages"],"unbalanced publication history")
        check(a["keys"]==b["keys"]==1024 and c["keys"]==992 and a["checkpoint_active_pages"]==384
              and a["commit_generations"]==257 and not a["ring_async_commits"] and
              not a["ring_relocated_pages"] and not a["checkpoint_retired_pages"],"wrong initial groups")
        check(b["ring_repack_splits"]==128*split and b["ring_repack_shrunk_pages"]==64*split
              and b["ring_packed_pages_saved"]==64*split and b["ring_async_commits"]==64
              and b["checkpoint_retired_pages"]==384 and b["ring_relocated_pages"]==384-64*split
              and b["ring_wraps"]==1 and b["commit_generations"]==321,"wrong first traversal")
        # 64 replacements, 16 DELs, 16 expiring SETs. The subsequent
        # expiry sweep can publish up to 16 further one-page tombstones.
        foreground = c["commit_generations"]-c["ring_async_commits"]-257
        check(96<=foreground<=112 and c["checkpoint_retired_pages"]==384+b["ring_relocated_pages"]+foreground
              and c["ring_relocated_pages"]-b["ring_relocated_pages"]==c["checkpoint_active_pages"]-c["ring_gap_pages"]
              and c["ring_async_commits"]>64 and r["written"]==[PAGE*c["pages_written"],0,0,0],
              "wrong final traversal")
        out.append([writer,r["reader"],"records" if split else "groups",b["ring_repack_splits"],
                    b["ring_relocated_pages"],b["pages_written"]-a["pages_written"],c["ring_relocated_pages"],
                    r["written"][0],r["checked"]])
    table(["Writer","Reader","Policy","First splits","First copies","First writes","All copies",
           "Total bytes","Verified"],out)


def audit(row,expected,log,name,*,spare=None):
    check(name in PILOTS+FULL,"unknown run")
    cleaner = row["cleaner"]
    policy = name.split("-")[0]
    split = policy=="records"
    check(cleaner["policy"]==policy and cleaner["enabled"]==int(split) and not cleaner["reopened"]
          and len(cleaner["counts"])==4,"unexpected packing policy")
    shrunk = []
    splits = merges = 0
    for item,c in zip(cleaner["counts"],row["cleaning"],strict=True):
        n,pages = item["splits"],item["shrunk_pages"]
        whole = c["ring_packed_pages_saved"]-pages
        # A four-source turn can have at most three boundaries. A
        # partial move can save one page without removing an extent.
        check(type(n) is type(pages) is int and 0<=pages<=n and (n>0)==split and whole>=0 and
              n+whole<=3*c["ring_async_commits"] and n<=c["ring_async_extents"],
              "impossible split or whole merge")
        splits += n
        merges += whole
        shrunk.append(pages)
    pilot = name in PILOTS
    m = check_packed(row,expected,log,"small-pilot" if pilot else "small",shrunk=shrunk,spare=spare)
    ledger = wrapped(row,expected,row["pages"],full_pass=False,shrunk=shrunk)
    io = row["load_io"]
    for count,size,owner in zip(io["num_read_ops"],io["bytes_read"],row["loaded"],strict=True):
        # No value cache. Each retired page must have been read at least
        # once, even if a read supplied several adjacent source extents.
        check(count>0 and size%PAGE==0 and size>=PAGE*max(count,owner["ring_retired_pages"]),
              "missing source reads")
    return dict(m,splits=splits,shrunk=sum(shrunk),merges=merges,ledger=ledger)


def progress(v,path):
    """Match slow exchanges to client sample gaps in a verified stream."""
    with gzip.open(path,"rt",encoding="ascii") as f:
        config = fields(next(f).split())
        check(next(f).startswith("PRELOAD "),"missing load")
        windows = [fields(next(f).split()[1:]) for _ in range(config["seconds"])]
        trace = json.loads(next(line[6:] for line in f if line.startswith("WATCH ")))
    _,workers,_,groups = classify(config,trace)
    watch = v["watch"]
    check(all(sum(group[k] for group in groups)==watch[total] for k,total in
              (("heads","exchanges"),("reads","late_followers"),("wait","wait_ns"))),
          "inconsistent progress totals")
    starts = [[a for a,_ in gaps] for gaps in workers]
    slow = reply = 0
    for slot,ready,sent,end,*_ in trace["exchanges"]:
        i = slot%config["clients"]%len(workers)
        if not overlaps(starts[i],workers[i],ready,end):
            slow += 1
            reply += end-sent>=THRESHOLD
    check(slow==groups[2]["heads"],"inconsistent unmatched exchanges")
    t = v["timing"]
    return windows,[f'{t["dispatch_p99_ns"]/1e6:.3f}',f'{t["rtt_p99_ns"]/1e6:.3f}',
                    watch["exchanges"],slow,reply,watch["late_followers"],groups[2]["reads"]]


def report(counter,folder=ARCHIVE,*,pilots_only=False):
    runtime = json.loads((folder/"runtime.json").read_text())
    runtimes(runtime)
    results,histories,plans = {},{},{}
    transfer,packing,reads,recovery,delay,periods,gaps = [],[],[],[],[],[],[]
    upper = [list(map(int,line.split())) for line in
             subprocess.check_output([counter,"--window-pages"],text=True).splitlines()]
    for name in PILOTS if pilots_only else PILOTS+FULL:
        pilot = name in PILOTS
        if pilot not in plans:
            plans[pilot] = plan(counter,pilot,pack_appends=True)
        expected = plans[pilot]
        row = json.loads((folder/(name+".json")).read_text())
        path = folder/(name+".txt.gz")
        log = schedule(path)
        m = audit(row,expected,log,name)
        v = row["verified"]
        d,q = v["deadlines"],row["settlement"]
        if name==PILOTS[0]:
            builds = row["binaries"]
        history = (v["digest"],v["history"],m["values"],row["append"]["preload"])
        check(row["binaries"]==builds and builds["towerd"]==runtime["binaries"]["towerd"] and
              histories.setdefault(pilot,history)==history,"different preload, versions or binaries")
        results[name] = row,expected,log,m
        net = m["retired"]-m["moved"]
        transfer.append([name,m["foreground"],m["clean"],m["moved"],net,f'{m["moved"]/net:.2f}',
                         m["written"]*PAGE,f'{m["written"]*PAGE/m["values"]:.2f}×'])
        io = row["load_io"]
        reads.append([name,sum(io["num_read_ops"]),sum(io["bytes_read"]),sum(io["bytes_written"]),
                      min(c["ring_min_free_pages"] for c in row["cleaning"]),
                      sum(o["probe_reads"] for o in row["loaded"])])
        later = sum(b["pages_written"]-a["pages_written"] for a,b in zip(q["stop"],q["quiet"],strict=True))
        packing.append([name,m["wraps"],m["retired"],m["splits"],m["shrunk"],m["merges"],
                        sum(o["ring_cleanup_pending"] for o in q["stop"]),later,f'{q["elapsed_ns"]/1e9:.3f}'])
        recovery.append([name,d["gets"],v["commands"]-d["gets"],m["data"],f'{row["ready_ns"]/1e9:.3f}',
                         f'{row["verify_ns"]/1e9:.2f}',v["checked"]])
        delay.append([name,d["late"],v["no_prior_wait"]["late_lower"],d["missed_seconds"],
                      f'{v["get_p99_ns"]/1e6:.3f}',f'{v["widths"]["8192"]["p99_ns"]/1e6:.3f}',
                      f'{v["get_p999_ns"]/1e6:.3f}',f'{d["set_p99_ns"]/1e6:.3f}'])
        if not pilot:
            data,observation = progress(v,path)
            gaps.append([name,*observation])
            early,late = boundaries(expected,m["ledger"],upper,data,row["pages"])
            for phase,start,end in (("Before cleaning",0,early),("Transition",early,late),("After reuse",late,60)):
                part = data[start:end]
                periods.append([name,phase,f"{start+1}–{end}",*(sum(w[k] for w in part)
                                for k in ("gets","late","own_late")),max(w["backlog"] for w in part)])
    table(["Run","Foreground pages","Cleaning commits","Copies","Freed","Copies/freed","Update bytes",
           "Bytes/value byte"],transfer)
    table(["Run","Wraps","Retired","Splits","Shrunk pages","Whole merges","Owners busy","Later writes",
           "Idle check s"],packing)
    table(["Run","Read commands","Read bytes","Write bytes","Minimum free pages","Probe reads"],reads)
    table(["Run","GETs","SETs","Replay pages","Ready s","Verify s","Verified"],recovery)
    table(["Run","Late GETs","Late without prior wait","Missed seconds","GET p99 ms","8 KiB p99 ms",
           "GET p99.9 ms","SET p99 ms"],delay)
    if periods:
        table(["Run","Phase","Seconds","GETs","Late","Late without prior wait","Peak end backlog"],periods)
        table(["Run","Dispatch p99 ms","Reply p99 ms","Slow exchanges","No poller gap",
               "Of those, slow reply","Late GETs behind slow exchanges","Behind those without gap"],gaps)
    return runtime,results


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counter",help="path to packed_pages")
    parser.add_argument("--folder",type=Path,default=ARCHIVE)
    parser.add_argument("--pilots-only",action="store_true")
    args = parser.parse_args()
    report(args.counter,args.folder,pilots_only=args.pilots_only)
