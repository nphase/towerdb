# SPDX-License-Identifier: BUSL-1.1
"""Audit routed batch sizes, physical controller traffic and the recovered schedule."""
import gzip
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from compact_report import table
from desktop_path import ROOT
from durable_report import check

sys.path.insert(0,str(ROOT/"tools"))
from stream_check import fields, verify

PAGE = 4096
ARCHIVE = ROOT/"docs/results/packed-capacity"


def schedule(path):
    # Process a complete stream, including every acknowledged version.
    with tempfile.TemporaryDirectory() as tmp:
        raw = Path(tmp)/"client"
        with gzip.open(path,"rb") as src,raw.open("xb") as dest:
            shutil.copyfileobj(src,dest)
        with raw.open(encoding="ascii") as f:
            p = fields(next(f).split())
            check(p["clients"]==16 and p["rate"]==16000 and p["preload_owners"]==4 and
                  p["poll_workers"]==2 and p.get("watch_cpu")==7 and "hot_keys" not in p,
                  "different capacity workload")
        result = verify(raw,deadlines=True,timing=True,wait_bounds=True)
        digest = hashlib.sha256()
        with raw.open("rb") as f:
            while chunk := f.read(1<<20):
                digest.update(chunk)
        return digest.hexdigest(),json.loads(json.dumps(result))


def plan(counter,pilot=False,*,pack_appends=False,population=None):
    check(population in (None,"expanded","sparse","spare") and not (pilot and population),"choose one population")
    args = [counter]+(["--pilot"] if pilot else ["--"+population] if population else [])
    if pack_appends:
        args.append("--pack-appends")
    rows = subprocess.check_output(args,text=True).splitlines()
    check(len(rows)==4,"expected four owners")
    return [tuple(map(int,line.split())) for line in rows]


def check_run(row,expected,log,pages,*,pilot=False,initial=False,timing=False,population=None,gap_seconds=None):
    """Check the workload and recovery evidence shared by both namespace sizes."""
    count = 65536 if pilot else {None:4194304,"expanded":6553600,"sparse":8650752}[population]
    seconds = gap_seconds if gap_seconds is not None else (5 if pilot else 60)
    v = row["verified"]
    digest,stream = log
    check(v.get("sparse_acks",0)==int(population=="sparse"),"unexpected acknowledgment format")
    check(row["keys"]==v["checked"]==v["persistent"]==sum(p[0] for p in expected)==count
          and row["seconds"]==seconds and row["rate"]==16000 and row["pages"]==pages and
          row["limit"]==count//4+8192 and v["expired"]==0,"unexpected population or geometry")
    builds = {"towerd","towerd_packed","tower_reads","latency_packed"} if timing else {"towerd","latency"}
    if gap_seconds is not None:
        check(not timing and not initial and not population and gap_seconds==(5 if pilot else 150),
              "wrong poll clock workload")
        builds = {"towerd","towerd_gaps","latency_gaps"}
    check(len(row["images"])==len(set(row["images"]))==4 and set(row["binaries"])==builds
          and all(len(bytes.fromhex(s))==32 for s in [*row["images"],*row["binaries"].values(),row["stream_sha256"]]),
          "bad run identities")
    check(v["version_mix"]==1 and v["commands"]==seconds*16000 and
          v["preload"]["groups"]==sum(p[1] for p in expected) and
          sum(p[3] for p in expected)==v["commands"]-v["deadlines"]["gets"] and
          sum(p[4] for p in expected)==v["widths"]["8192"]["sets"],"batch or write count mismatch")
    if initial:
        # The first pass predated the size histograms and raw archive.
        for k in ("digest","history","commands","seconds","widths"):
            target = stream[k]
            if k=="widths":
                target = {s:{op:h[op] for op in ("gets","sets")} for s,h in target.items()}
            check(v[k]==target,"different initial schedule")
    else:
        check(row["stream_sha256"]==digest and v==dict(stream,checked=count,persistent=count,expired=0),
              "archived stream does not match recovery report")
    d = v["deadlines"]
    check(d["late"]==v["late_gets"] and d["target_ns"]==250000 and
          d["meets_get_p99"]==(d["late"]<=d["gets"]//100) and
          0<=v["no_prior_wait"]["late_lower"]<=d["late"]<=d["gets"] and
          0<v["get_p99_ns"]<=v["get_p999_ns"] and v["preload"]["elapsed_ns"]>0 and row["verify_ns"]>0,
          "bad deadline or elapsed time")
    before,opened,final = row["load_io"],row["open_io"],row["final_io"]
    for io in (before,opened,final):
        check(set(io)=={"num_read_ops","bytes_read","bytes_written"} and
              all(len(a)==4 and all(type(x) is int and x>=0 for x in a) for a in io.values()),
              "invalid device counters")
    check(opened["bytes_written"]==final["bytes_written"]==[0]*4,"write on restart or scan")
    check(all(len(row[k])==4 for k in ("loaded","reopened","replay")),"missing shard")
    for i,(keys,*_) in enumerate(expected):
        old,new,r = (row[k][i] for k in ("loaded","reopened","replay"))
        check(old["keys"]==new["keys"]==keys and new["commit_generations"]==old["commit_generations"]
              and r["pages"]==old["ring_data_pages"]==new["ring_data_pages"],
              "recovered a different population or generation")
        check(before["bytes_written"][i]==old["pages_written"]*PAGE and new["pages_written"]==0,
              "unexpected device writes")
        check(r["peak"]==8 and 0<r["ns"]<=row["ready_ns"],"wrong replay depth or duration")
        reads = final["num_read_ops"][i]-opened["num_read_ops"][i]
        size = final["bytes_read"][i]-opened["bytes_read"][i]
        check(reads>=2*keys and reads%2==0 and size%(2*PAGE)==0 and PAGE*reads<=size<=3*PAGE*reads,
              "missing GET or PTTL reads")


def audit(row,expected,log,*,pilot=False,initial=False,timing=False):
    pages = 12288 if pilot else 300032
    check_run(row,expected,log,pages,pilot=pilot,initial=initial,timing=timing)
    return unwrapped(row,expected,pages)


def unwrapped(row,expected,pages):
    opened,final = row["open_io"],row["final_io"]
    rows = []
    for i,(keys,groups,packed,sets,large) in enumerate(expected):
        old,r = row["loaded"][i],row["replay"][i]
        data = r["pages"]
        commits = old["commit_generations"]-groups-1
        # A publication contains 1..8 timed writes. Each large record
        # consumes at least two more pages than its base contribution.
        check((sets+7)//8<=commits<=sets and
              packed+commits+2*large<=data<=packed+sets+2*large and data<(pages-514)*.95 and
              not any(old[k] for k in ("ring_wraps","ring_retired_pages","ring_relocated_pages")),
              "unexpected packing, cleanup or commit count")
        check(old["pages_written"]==data+old["commit_generations"]+2,"unexpected guard writes")
        check(r["windows"]==(data+31)//32,"wrong replay coverage")
        # Three attach reads plus 21 metadata reads. Each overwrite
        # must consult the previous full key, including repeated SETs.
        probes = opened["num_read_ops"][i]-r["windows"]-24
        extra = opened["bytes_read"][i]-PAGE*(data+528)
        check(probes>=sets and PAGE*(probes+2*large)<=extra<=3*PAGE*probes and extra%PAGE==0,
              "missing replay reads")
        reads = final["num_read_ops"][i]-opened["num_read_ops"][i]
        rows.append([i,keys,groups,packed,sets,commits,data,r["windows"],probes-sets,reads-2*keys])
    return rows


def stalls(path,verified):
    from pulse_report import SECOND, classify
    from versioned_pulse import predictions, unobserved

    with gzip.open(path,"rt",encoding="ascii") as f:
        config = fields(next(f).split())
        check(next(f).startswith("PRELOAD "),"missing load in watched stream")
        windows = [fields(next(f).split()[1:]) for _ in range(config["seconds"])]
        trace = json.loads(next(line[6:] for line in f if line.startswith("WATCH ")))
    _,workers,joint,groups = classify(config,trace)
    watch = verified["watch"]
    check(sum(g["heads"] for g in groups)==watch["exchanges"] and
          sum(g["reads"] for g in groups)==watch["late_followers"] and
          sum(g["wait"] for g in groups)==watch["wait_ns"], "inconsistent stall classes")
    table(["Overlap of at least 5 ms","Slow exchanges","Late GETs behind them","Prior wait, s"],
          [(label,g["heads"],g["reads"],f'{g["wait"]/1e9:.3f}') for label,g in
           zip(("Both pollers and observer","Own poller only or partial overlap","No matching poller gap"),
               groups,strict=True)])
    unobserved(config,trace,workers,groups[2])
    # Clip existing >=5 ms intersections at the old forecast boundaries,
    # retaining partial intervals so the inside and outside times add up.
    bands = predictions(trace["phase_ns"],len(windows)*SECOND)
    inside = sum(max(0,min(b,d)-max(a,c)) for a,b in joint for c,d in bands)
    print(f"Common gaps of at least 5 ms totaled {sum(b-a for a,b in joint)/1e6:.3f} ms. "
          f"Of this time, {inside/1e6:.3f} ms fell in the previously predicted interval.\n")
    worst = verified["deadlines"]["worst_second"]
    table(["Arrival second","GETs","Late GETs","Late without prior wait","Backlog at end",
           "GET p99 ms","Dispatch p99 ms","Reply p99 ms"],
          [[w["second"],w["gets"],w["late"],w["own_late"],w["backlog"],
            *(f'{w[k]/1e6:.3f}' for k in ("p99_ns","dispatch_p99_ns","rtt_p99_ns"))]
           for w in windows if abs(w["second"]-worst)<=2])


def report(counter,folder=ARCHIVE):
    log = schedule(folder/"full.txt.gz")
    expected = plan(counter)
    runs = []
    for name in ("initial","full"):
        row = json.loads((folder/(name+".json")).read_text())
        pages = audit(row,expected,log,initial=name=="initial")
        v = row["verified"]
        runs.append([name,f'{v["preload"]["elapsed_ns"]/1e9:.2f}',f'{v["get_p99_ns"]/1e6:.3f}',
                     f'{v["get_p999_ns"]/1e6:.3f}',v["late_gets"],v["no_prior_wait"]["late_lower"],
                     v["deadlines"]["missed_seconds"],f'{row["ready_ns"]/1e9:.2f}',v["checked"]])
        if name=="initial":
            server = row["binaries"]["towerd"]
        else:
            check(row["binaries"]["towerd"]==server,"different storage engines")
    table(["Trial","Load s","GET p99 ms","GET p99.9 ms","Late","Late without prior wait",
           "Missed seconds","Ready s","Verified"],runs)
    table(["Bytes","Keys","GETs","SETs","Late GETs","Allowed","GET p99 ms","GET p99.9 ms"],
          [[n,row["keys"]//128*q,h["gets"],h["sets"],h["late"],h["gets"]//100,
            f'{h["p99_ns"]/1e6:.3f}',f'{h["p999_ns"]/1e6:.3f}']
           for n,q in ((128,112),(512,15),(8192,1)) for h in [v["widths"][str(n)]]])
    table(["Owner","Keys","Batches","Initial pages","SETs","SET commits","Final pages",
           "Replay windows","Extra probes","Extra scan reads"],pages)
    stalls(folder/"full.txt.gz",v)
    return row,expected,log


if __name__=="__main__":
    report(*sys.argv[1:2])
