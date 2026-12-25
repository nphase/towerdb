# SPDX-License-Identifier: BUSL-1.1
"""Isolated four-controller interruption during a resumed mixed-width schedule."""
import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import uuid

from desktop_path import ROOT
from durable_report import check
from packed_capacity_trial import snapshot
from replay_trial import digest

sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]


def cut(proc,writer,log,seconds):
    limit = time.monotonic()+600
    with Path(log.name).open("rb") as observations:
        while True:
            offset = observations.tell()
            line = observations.readline()
            if line.startswith(f"WINDOW second={seconds} ".encode()) and line.endswith(b"\n"):
                break
            check(proc.poll() is None and writer.poll() is None and time.monotonic()<limit,
                  "missed interruption")
            if not line.endswith(b"\n"):
                observations.seek(offset)
                time.sleep(.002)
    # Give each socket an opportunity to issue its next command.
    writer.send_signal(signal.SIGSTOP)
    time.sleep(.04)
    writer.kill()
    check(writer.wait(10)==-signal.SIGKILL,"expected process loss")


def exercise(root,out,pilot):
    from resume_capacity import HOST, certificates, env, four_controllers, kill, serve, target
    from sparse_epochs import Plan, audit, write
    p = Plan(65536,3,3) if pilot else Plan(1048576,4,90)
    pages = 4608 if pilot else 45056
    out.mkdir()
    result = dict(plan=asdict(p),pages=pages,binaries={k:digest(Path(k)) for k in ("latency","towerd")})
    images = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(pages*4096)
    certificates(root)
    layout = four_controllers(root)
    layout.write_text(layout.read_text().replace("tcp ","tcp-rotate512 ",1))
    settings = dict(limit=p.keys//4+8192,mtls=(HOST,root),nvme_set=layout,startup=120)
    options = ["--ring","--word-index","--coalesce-mset","--work-budgets","--async-probes",
               "--async-reclaim","--coalesce-reclaim","--group-sets","8","--pace-groups",
               "--rotate-accept","--adaptive-wake","--poll-us","250","--replay-depth","8",
               "--scale-reclaim","--pack-reclaim"]
    connection = ["--tls",HOST,root/"server-ca.crt",root/"client.crt",root/"client.key","6502"]
    journal = out/"epochs"
    result["completed"] = []
    result["cut_second"] = 1 if pilot else 3
    with target(root,images,"write") as device:
        with serve(4,"--initialize",*options,"--pack-appends","--pack-reclaim-records",
                   "--ring-start-pct","90",**settings) as (writer,client):
            def run(index,prior,log):
                cmd = ["taskset","-c","10,11","./latency",*p.args(index,connection)]
                print("START",index,flush=True)
                with subprocess.Popen(cmd,env=env,stdin=prior,stdout=log) as proc:
                    try:
                        if index==p.epochs-1:
                            cut(proc,writer,log,result["cut_second"])
                        status = proc.wait(900)
                    finally:
                        if proc.poll() is None:
                            kill(proc)
                if index<p.epochs-1:
                    check(status==0,"early interruption")
                    result["completed"].append(snapshot(client.info()))
                return status

            def emit(row):
                print(json.dumps(row,sort_keys=True),flush=True)

            check(write(journal,p,client,run,scratch=root,report=emit)==4,"expected interrupted client")
        result["written"] = device()
    result["images"] = [digest(path) for path in images]
    with target(root,images,"read") as device:
        before = time.monotonic_ns()
        with serve(4,*options,"--ring-start-pct","95",**settings) as (proc,client):
            result["ready_ns"] = time.monotonic_ns()-before
            result["recovered"] = snapshot(client.info())
            print("OPEN",result["ready_ns"],flush=True)
            result["verification"] = audit(journal,client,scratch=root,report=lambda row:None)
            kill(proc)
        result["read"] = device()
    check(result["images"]==[digest(path) for path in images] and
          result["read"]["bytes_written"]==[0]*4,"reopen changed storage")
    with (out/"result.json").open("x") as f:
        json.dump(result,f,sort_keys=True,indent=2)
        f.write("\n")
    print("VERIFIED",result["verification"],flush=True)


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out",type=Path)
    cli.add_argument("--pilot",action="store_true")
    args = cli.parse_args()
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"requires isolated Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    os.sched_setaffinity(0,{9})
    with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
        exercise(Path(folder),args.out,args.pilot)
