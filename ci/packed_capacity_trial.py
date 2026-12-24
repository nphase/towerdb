# SPDX-License-Identifier: BUSL-1.1
"""Run a variable-width version stream, kill both processes and check every key."""
import argparse
import gzip
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import uuid

from desktop_path import ROOT
from durable_report import check
from replay_trial import digest

OWNERS = 4
RATE = 16000
FIELDS = ("keys", "commit_generations", "ring_data_pages", "ring_relocated_pages",
          "ring_retired_pages", "ring_wraps", "pages_written", "probe_reads")


def snapshot(info):
    check(info["native_mtls"] and info["durability"]=="durable" and info["word_index"] and
          info["replay_depth"]==8 and not info["cache_mib"] and not info["rejected_commands"]
          and not info["storage_refusals"], "unexpected setting or refused request")
    return [{k:info[f"reactor_{i}_{k}"] for k in FIELDS} for i in range(OWNERS)]


def exercise(root,out,pilot):
    from resume_capacity import HOST, certificates, four_controllers, kill, resident, serve, target
    from route_trial import measure
    from stream_check import verify

    count,pages,seconds = (65536,12288,5) if pilot else (4194304,300032,60)
    check(shutil.disk_usage(root).free > pages*4096*OWNERS+64*1024**2, "insufficient shared memory")
    images = {root/f"disk{i}":uuid.uuid4() for i in range(OWNERS)}
    for path in images:
        with path.open("xb") as f:
            f.truncate(pages*4096)
    certificates(root)
    layout = four_controllers(root)
    layout.write_text(layout.read_text().replace("tcp ","tcp-rotate512 ",1))
    options = ["--ring","--ring-start-pct","95","--word-index","--coalesce-mset",
               "--work-budgets","--async-probes","--async-reclaim","--coalesce-reclaim",
               "--group-sets","8","--pace-groups","--rotate-accept","--adaptive-wake",
               "--poll-us","250","--replay-depth","8"]
    limit = count//4+8192
    settings = dict(limit=limit,mtls=(HOST,root),nvme_set=layout,startup=120)
    cmd = ["taskset","-c","7,10,11","./latency","--versioned-mix","--preload-msetnx","4",
           "--windows-stream","--poll-workers","2","--watch-cpu","7","--tls",HOST,root/"server-ca.crt",
           root/"client.crt",root/"client.key","6502","16",str(RATE),str(seconds),str(count),"8192"]
    data = dict(keys=count,pages=pages,limit=limit,rate=RATE,seconds=seconds,
                binaries={name:digest(Path(name)) for name in ("towerd","latency")})
    with target(root,images,"load") as device:
        with serve(OWNERS,"--initialize",*options,**settings) as (proc,client):
            check(client.dbsize()==0,"target is not empty")
            print("START",count,flush=True)
            trial = measure(root,cmd,proc,capacity=True,timeout=900)
            check(not trial["status"] and client.dbsize()==count,"refusal or missing record")
            data["loaded"] = snapshot(client.info())
            data["writer_kib"] = resident(proc.pid)
            kill(proc)
        data["load_io"] = device()
    print("KILLED",count,[o["ring_data_pages"] for o in data["loaded"]],flush=True)
    stream = root/"client"
    data["stream_sha256"] = digest(stream)
    data["images"] = [digest(path) for path in images]
    with target(root,images,"open") as device:
        before = time.monotonic_ns()
        with serve(OWNERS,*options,**settings) as (proc,client):
            data["ready_ns"] = time.monotonic_ns()-before
            info = client.info()
            data["reopened"] = snapshot(info)
            data["open_io"] = device()
            data["replay"] = [{k:info[f"reactor_{i}_replay_{k}"] for k in ("ns","pages","windows","peak")}
                              for i in range(OWNERS)]
            check(client.dbsize()==count and all(old[k]==new[k] for old,new in
                  zip(data["loaded"],data["reopened"],strict=True) for k in FIELDS[:3]),"recovery mismatch")
            print("OPEN",data["ready_ns"],flush=True)
            start = time.monotonic_ns()
            data["verified"] = verify(stream,client,deadlines=True,timing=True,wait_bounds=True,population_wait_ms=0)
            data["verify_ns"] = time.monotonic_ns()-start
            data["reader_kib"] = resident(proc.pid)
            kill(proc)
        data["final_io"] = device()
    check(data["final_io"]["bytes_written"]==[0]*OWNERS and
          data["images"]==[digest(path) for path in images],"recovery changed a namespace")
    with out.with_suffix(".txt.gz").open("xb") as raw:
        with gzip.GzipFile(filename="",mode="wb",fileobj=raw,mtime=0) as archive, stream.open("rb") as log:
            shutil.copyfileobj(log,archive)
    with out.open("x") as f:
        json.dump(data,f,sort_keys=True,indent=2)
        f.write("\n")
    print("VERIFIED",data["verified"]["checked"],data["verify_ns"],flush=True)


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out",type=Path)
    cli.add_argument("--pilot",action="store_true")
    args = cli.parse_args()
    check(args.out.suffix==".json" and not args.out.exists() and not args.out.with_suffix(".txt.gz").exists(),
          "choose a fresh .json output path")
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"use the private Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    os.sched_setaffinity(0,{9})
    with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
        exercise(Path(folder),args.out,args.pilot)
