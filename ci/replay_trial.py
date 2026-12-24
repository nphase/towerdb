# SPDX-License-Identifier: BUSL-1.1
"""Time read-only restart on temporary SPDK namespaces, then check every value."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

from cache_schedule import payload
from desktop_path import ROOT
from durable_report import check

PAGE = 4096
ORDER = (1,4,8,2,2,8,4,1)
SINGLE = ((1,False),(8,True),(1,True),(8,False))


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()


def interrupt(root,images,cmd,output,seastar,windows):
    """Observe actual reads before SIGKILL and prove the scan never finished."""
    from resume_capacity import kill,target
    from spdk_group import env
    with target(root,images,"stop",read_delay_us=400) as media:
        base = media()["num_read_ops"][0]
        proc = subprocess.Popen(cmd,env=env,stdout=subprocess.PIPE)
        try:
            end = time.monotonic()+30
            while True:
                seen = media()["num_read_ops"][0]-base
                check(proc.poll() is None and time.monotonic()<end,"replay exited or stalled")
                if seen>=100:
                    break
            kill(proc)
            out,_ = proc.communicate(timeout=10)
            final = media()
            done = final["num_read_ops"][0]-base
            check(100<=seen<=done<windows and b"TowerDB ready" not in out and
                  final["bytes_written"]==[0]*4,"kill did not interrupt read-only replay")
        finally:
            if proc.poll() is None:
                kill(proc)
    output.write(json.dumps(dict(stopped_seastar=seastar,observed=seen,after=done,
                                 windows=windows,writes=final["bytes_written"]))+"\n")
    output.flush()
    print("INTERRUPTED",seastar,seen,done,windows,flush=True)


def exercise(root,n,count,pages,sequence,output,*,cuts=False):
    from resume_capacity import HOST, certificates, four_controllers, kill, serve, target
    from spdk_group import command, env
    from wide_trial import groups, key

    images = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
    for p in images:
        with p.open("xb") as f:
            f.truncate(pages*PAGE)
    ids = groups(n,count)
    limit = max(map(len,ids))+8
    check(all((len(group)+len(group[::32]))*3 < (pages-514)*.9 for group in ids),
          "experiment requires no automatic cleaning")
    layout = None
    if n>1:
        certificates(root)
        layout = four_controllers(root)
        layout.write_text(layout.read_text().replace("tcp ","tcp-rotate512 ",1))
    options = ("--ring","--ring-start-pct","95","--word-index","--coalesce-mset")
    def start(width,seastar,*extra):
        return serve(n,*options,*extra,"--replay-depth",str(width),limit=limit,startup=120,
                     nvme_set=layout,mtls=(HOST,root) if n>1 else None,seastar=seastar)

    with target(root,images,"init"):
        with start(1,False,"--initialize") as (proc,client):
            for group in ids:
                for changed,part in enumerate((group,group[::32])):
                    for i in range(0,len(part),7):
                        batch = {key(k):payload(k,changed) for k in part[i:i+7]}
                        ok = client.mset(batch) if changed else client.msetnx(batch)
                        check(ok,"conditional load or replacement refused")
            info = client.info()
            check(client.dbsize()==count and info["storage_refusals"]==0,"incorrect load")
            kill(proc)
    print("POPULATED",n,count,flush=True)
    before = [digest(p) for p in images]
    binaries = [digest(Path("./towerd")),digest(Path("./towerd_seastar"))]
    for i,(width,seastar,delay) in enumerate(sequence,1):
        if cuts:
            check(n==1 and width==8 and not delay,"invalid interruption layout")
            cmd = command(1,*options,"--replay-depth","8",limit=limit,seastar=not seastar)
            interrupt(root,images,cmd,output,not seastar,(3*(count+len(ids[0][::32]))+31)//32)
        with target(root,images,i,read_delay_us=delay) as media:
            begin = time.monotonic_ns()
            with start(width,seastar) as (proc,client):
                ready = time.monotonic_ns()-begin
                info = client.info()
                opened = media()
                check(info["replay_depth"]==width and bool(info.get("native_mtls"))==(n>1) and info["word_index"] and
                      info["commit_generations"]>n and info["storage_refusals"]==0 and
                      client.dbsize()==count,"server settings or recovered size")
                stats = []
                for j,group in enumerate(ids):
                    prefix = f"reactor_{j}_" if n>1 else ""
                    stats.append([info[prefix+"replay_"+field] for field in ("ns","pages","windows","peak")])
                    for b in range(0,len(group),32):
                        part = group[b:b+32]
                        expected = [payload(k,int(offset==0)) for offset,k in enumerate(part)]
                        check(client.mget([key(k) for k in part])==expected,"stale or misplaced value")
                kill(proc)
            check(media()["bytes_written"]==[0]*4,"unexpected write on reopen")
        row = dict(owners=n,keys=count,geometry=pages,counts=list(map(len,ids)),binaries=binaries,
                   depth=width,seastar=seastar,delay_us=delay,ready_ns=ready,replay=stats,images=before,
                   generation=info["commit_generations"],reads=opened["num_read_ops"],
                   read_bytes=opened["bytes_read"],writes=opened["bytes_written"],verified=count)
        output.write(json.dumps(row,sort_keys=True)+"\n")
        output.flush()
        print("VERIFIED",n,i,width,seastar,ready,max(v[0] for v in stats),flush=True)

    # Flip one byte of a committed, superseded payload while the target
    # is stopped. The writer has already been killed. No live device paths
    # or existing images can be supplied to this fixture.
    image = next(iter(images))
    at = 2*PAGE+1024
    with image.open("r+b") as f:
        f.seek(2*PAGE)
        check(f.read(4)==b"TDR1","first data extent")
        f.seek(at)
        old = f.read(1)
        f.seek(at)
        f.write(bytes([old[0]^1]))
    with target(root,images,"damaged") as media:
        for seastar in ((False,True) if n==1 else (False,)):
            cmd = command(n,*options,"--replay-depth","8",nvme_set=layout,seastar=seastar,limit=limit)
            bad = subprocess.run(cmd,env=env,capture_output=True,timeout=60)
            check(bad.returncode and b"record CRC32C" in bad.stderr and b"TowerDB ready" not in bad.stdout,
                  f"damaged committed record accepted or wrong error {bad.stderr[-200:]}")
        check(media()["bytes_written"]==[0]*4,"wrote to damaged image")
    with image.open("r+b") as f:
        f.seek(at)
        f.write(old)
    check(before==[digest(p) for p in images],"image changed across restarts")
    output.write(json.dumps(dict(owners=n,identical=True,corrupt_refusals=1 if n==4 else 2))+"\n")
    output.flush()
    print("CORRUPTION REJECTED",n,flush=True)


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out",type=Path)
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--pilot",action="store_true")
    mode.add_argument("--interrupt",action="store_true")
    args = cli.parse_args()
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"use the private Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    os.sched_setaffinity(0,{9})
    with args.out.open("x") as output:
        if args.interrupt:
            with tempfile.TemporaryDirectory(dir="/dev/shm") as root:
                exercise(Path(root),1,65536,262144,[(8,True,0),(8,False,0)],output,cuts=True)
            sys.exit(0)
        with tempfile.TemporaryDirectory(dir="/dev/shm") as root:
            sequence = [(width,False,0) for width in ((1,8) if args.pilot else ORDER)]
            size = 8192 if args.pilot else 196608
            exercise(Path(root),4,size,size+512,sequence,output)
        with tempfile.TemporaryDirectory(dir="/dev/shm") as root:
            sequence = [(width,seastar,delay) for delay in (0,100)
                        for width,seastar in (SINGLE[:2] if args.pilot else SINGLE+SINGLE[::-1])]
            exercise(Path(root),1,8192,32768,sequence,output)
