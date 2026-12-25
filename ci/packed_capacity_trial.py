# SPDX-License-Identifier: BUSL-1.1
"""Run a variable-width version stream, kill both processes and check every key."""
import argparse
from contextlib import contextmanager, ExitStack
import gzip
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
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


@contextmanager
def recordings(folder,commands,data,wire=False,progress=False,work=False,*,gap_path=None,cpu_path=None):
    check(cpu_path is None or gap_path is not None,"thread clocks require socket gap timing")
    if gap_path is not None:
        from owner_watch import sealed_recording
        from spare_clock import STRIDE, save
        check(folder is None and sys.byteorder=="little","use the isolated socket timing build")
        data["binaries"]["towerd_gaps"] = digest(Path("towerd_gaps"))
        with ExitStack() as stack:
            fd = stack.enter_context(sealed_recording(OWNERS*STRIDE))
            opts = dict(gap_fd=fd)
            if cpu_path is not None:
                from gap_cpu import CPU_STRIDE, save_cpu
                from owner_watch import recorder
                check(not cpu_path.exists(),"use a fresh CPU recording")
                opts["gap_cpu_fd"] = stack.enter_context(sealed_recording(OWNERS*CPU_STRIDE))
                opts["watch_fd"] = stack.enter_context(recorder(OWNERS,timing=True))
            yield {},opts,None
            save(fd,gap_path,data)
            if cpu_path is not None:
                save_cpu(opts["gap_cpu_fd"],opts["watch_fd"],fd,cpu_path,data)
        return
    if folder is None:
        yield {},{},None
        return
    from owner_watch import recorder, sealed_recording
    folder.mkdir(mode=0o700)
    check(sys.byteorder=="little","timing requires little-endian Linux")
    with ExitStack() as stack:
        def allocate(n):
            return stack.enter_context(sealed_recording(n))
        owners = stack.enter_context(recorder(4))
        requests = allocate(commands*264)
        exchanges = allocate(960000*48)
        target = allocate(32+(1<<22)*48)
        polls = allocate(32)
        data["binaries"].update({b:digest(Path(b)) for b in ("towerd_packed","tower_reads")})
        storage = dict(read_fd=target)
        server = dict(watch_fd=owners,request_fd=requests,poll_fd=polls,packed_clock=True)
        if wire:
            stride = 8+655360*40
            storage["receive_fd"] = allocate(OWNERS*stride)
            server["send_fd"] = allocate(OWNERS*stride)
            if progress:
                storage["poll_group_fd"] = allocate(64+(1<<19)*32)
                if work:
                    storage["work_fd"] = allocate(88+(1<<20)*24)
                    storage["aio_calls"] = work==2
        yield storage,server,exchanges
        # Every writer has exited. Do not copy unused target slots or
        # partial results on an interrupted experiment.
        version,n,completed,delay = struct.unpack("<4Q",os.pread(target,32,0))
        check(version==3 and 0<n==completed<=1<<22 and not delay,"incomplete target trace")
        data["trace"] = {}
        for name,fd,count in (("server",requests,commands*264),("client",exchanges,commands*48),
                              ("nvme",target,32+48*n),("owners",owners,os.fstat(owners).st_size)):
            path = folder/name
            with path.open("xb") as dest:
                for pos in range(0,count,1<<20):
                    dest.write(os.pread(fd,min(count-pos,1<<20),pos))
            check(path.stat().st_size==count,"short endpoint capture")
            data["trace"][name] = digest(path)
        if wire:
            data["transport"] = {}
            for name,fd in (("send",server["send_fd"]),("receive",storage["receive_fd"])):
                path = folder/name
                with path.open("xb") as dest:
                    for i in range(OWNERS):
                        n, = struct.unpack("<Q",os.pread(fd,8,i*stride))
                        check(0<n<=655360,"missing transport reads")
                        size = 8+n*40
                        chunk = os.pread(fd,size,i*stride)
                        check(len(chunk)==size,"short transport stream")
                        dest.write(chunk)
                data["transport"][name] = digest(path)
            if progress:
                fd = storage["poll_group_fd"]
                head = os.pread(fd,64,0)
                first,last,calls,events,n,registrations,mask,threshold = struct.unpack("<8Q",head)
                check(0<first<last and calls and events and n<=1<<19 and registrations>=4 and
                      mask==15 and threshold==250000,"missing target poll group")
                path = folder/"epoll"
                with path.open("xb") as dest:
                    dest.write(head)
                    dest.write(os.pread(fd,n*32,64))
                check(path.stat().st_size==64+n*32,"short target polling trace")
                data["poll_group"] = digest(path)
                if work:
                    fd = storage["work_fd"]
                    head = os.pread(fd,88,0)
                    version,steps,count,other,issued,done,sends,reads,*io = struct.unpack("<11Q",head)
                    check(version==work and steps==n and count<=1<<20 and other==0
                          and issued==done==completed and sends and reads,"incomplete target work")
                    check(sum(io)==(issued if version==2 else 0),"missing or repeated bdev call")
                    size = 88 if version==2 else 64
                    path = folder/"work"
                    with path.open("xb") as dest:
                        dest.write(head[:size])
                        dest.write(os.pread(fd,count*24,88))
                    check(path.stat().st_size==size+count*24,"short target work log")
                    data["target_work"] = digest(path)


def settle(client,count,info,*,trigger=95):
    """Let any pending slices finish before attributing final controller writes."""
    from settle_cleaning import HOLD_NS, idle, sample
    check(info["scale_reclaim"] and info["pack_reclaim"] and info["ring_start_pct"]==trigger,
          "different reclamation policy")
    start = time.monotonic_ns()
    result = dict(stop=sample(info))
    while time.monotonic_ns()-start<600*10**9:
        before = sample(info)
        if idle(before,count):
            time.sleep(HOLD_NS/1e9)
            info = client.info()
            after = sample(info)
            if after==before:
                result.update(elapsed_ns=time.monotonic_ns()-start,quiet=before,confirmed=after)
                return info,result
        else:
            time.sleep(.05)
            info = client.info()
    raise ValueError("cleanup did not settle within ten minutes")


def exercise(root,out,pilot,timing=False,independent=False,wire=False,progress=False,work=False,
             wrap=False,append_test=None,cleaner=None,spare=None,gap_cpu=False):
    from resume_capacity import HOST, certificates, four_controllers, kill, resident, serve, target
    from route_trial import measure
    from stream_check import verify

    count,pages,seconds = (65536,12288,5) if pilot else (4194304,300032,60)
    if spare:
        check(not cleaner,"choose one cleaner experiment")
        cleaner = "records"
    if cleaner:
        check(cleaner in ("groups","records") and not wrap and not append_test,"unexpected comparison")
        append_test = "small"
    if append_test in ("expanded","sparse"):
        check(not pilot,"the larger populations require full runs")
        count = 8650752 if append_test=="sparse" else 6553600
    pack = append_test in ("packed","small","expanded","sparse")
    wrap = wrap or bool(append_test)
    if wrap:
        check(not timing and not independent,"use the ordinary build for turnover")
        if append_test=="sparse":
            pages = 375808
        elif append_test=="small":
            pages = 4608 if pilot else 171008
        else:
            pages = (6656 if append_test else 6144) if pilot else 263168
    if spare:
        from spare_clock import geometry
        pages,seconds = geometry(spare,pilot)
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
    if wrap:
        options.extend(["--scale-reclaim","--pack-reclaim"])
    if independent:
        options.extend(["--resume-gets","independent"])
    settings = dict(limit=limit,mtls=(HOST,root),nvme_set=layout,startup=120)
    cmd = ["taskset","-c","7,10,11","./latency","--versioned-mix","--preload-msetnx","4",
           "--windows-stream","--poll-workers","2","--watch-cpu","7","--tls",HOST,root/"server-ca.crt",
           root/"client.crt",root/"client.key","6502","16",str(RATE),str(seconds),str(count),"8192"]
    if append_test=="sparse":
        cmd.insert(5,"--sparse-acks")
    if timing:
        cmd[3] = "./latency_packed"
    if spare:
        cmd[3] = "./latency_gaps"
    data = dict(keys=count,pages=pages,limit=limit,rate=RATE,seconds=seconds,
                binaries={name:digest(Path(name)) for name in ("towerd",Path(cmd[3]).name)})
    folder = out.with_suffix(".clocks") if timing else None
    gap_path = out.with_suffix(".gaps.gz") if spare else None
    if spare:
        check(not gap_path.exists(),"choose a fresh gap recording path")
        data["spare"] = dict(layout=spare)
    cpu_path = out.with_suffix(".cpu.gz") if gap_cpu else None
    with recordings(folder,seconds*RATE,data,wire,progress,work,
                    gap_path=gap_path,cpu_path=cpu_path) as (device_opts,server_opts,fd), \
            target(root,images,"load",**device_opts) as device:
        load_options = [*options,"--pack-appends"] if pack else options
        if cleaner=="records":
            load_options.append("--pack-reclaim-records")
        with serve(OWNERS,"--initialize",*load_options,**settings,**server_opts) as (proc,client):
            check(client.dbsize()==0,"target is not empty")
            print("START",count,flush=True)
            if timing:
                from spdk_group import env
                with (root/"client").open("xb") as log:
                    subprocess.run(cmd,stdout=log,timeout=900,check=True,pass_fds=(fd,),
                                   env=dict(env,TOWER_PACKED_FD=str(fd)))
            else:
                try:
                    begin = time.monotonic_ns()
                    trial = measure(root,cmd,proc,capacity=True,timeout=900)
                    check(not trial["status"],"refused write")
                    if spare:
                        from owner_watch import extract_origin
                        end = time.monotonic_ns()
                        origin,stream = extract_origin((root/"client").read_bytes())
                        check(begin<=origin and origin+seconds*10**9<=end,"bad schedule bounds")
                        data["spare"].update(begin=begin,origin=origin,end=end)
                        (root/"client").write_bytes(stream)
                        del stream
                except (subprocess.SubprocessError,ValueError):
                    if wrap and (root/"client").exists():
                        with out.with_suffix(".failed.txt").open("xb") as f:
                            f.write((root/"client").read_bytes())
                    raise
            if wrap:
                info,data["settlement"] = settle(client,count,client.info())
                if cleaner:
                    enabled = info["pack_reclaim_records"]
                    check(enabled==int(cleaner=="records"),"unexpected record packing setting")
                    counts = []
                    for i in range(OWNERS):
                        fields = {}
                        for k in ("splits","shrunk_pages"):
                            name = f"reactor_{i}_ring_repack_{k}"
                            check((name in info)==bool(enabled),"unexpected packing counters")
                            fields[k] = info.get(name,0)
                        counts.append(fields)
                    data["cleaner"] = dict(policy=cleaner,enabled=enabled,counts=counts)
                data["cleaning"] = [{k:info[f"reactor_{i}_{k}"] for k in
                                     ("ring_async_commits","ring_packed_pages_saved","ring_min_free_pages",
                                      "ring_async_extents","ring_limit_hits")} for i in range(OWNERS)]
            check(client.dbsize()==count,"missing record")
            if not wrap:
                info = client.info()
            if append_test:
                check(info["pack_appends"]==int(pack),"wrong append packing mode")
                data["append"] = dict(trial=append_test,enabled=info["pack_appends"],
                                      preload=[{k:info[f"reactor_{i}_mset_{k}"] for k in
                                                ("commits","extents","pages","commands")} for i in range(OWNERS)])
            data["loaded"] = snapshot(info)
            check(info["independent_gets"]==info["resume_gets"]==int(independent)
                  and not info["maintenance_gets"],"wrong owner scheduling policy")
            if independent:
                counters = ("before_clean_gets","queued_commit_gets","independent_gets","independent_checks")
                data["advanced"] = [{k:info[f"reactor_{i}_ring_{k}"] for k in counters} for i in range(4)]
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
            if append_test:
                check(not info["pack_appends"],"must reopen without append packing")
                data["append"]["reopened"] = info["pack_appends"]
            if cleaner:
                check(not info["pack_reclaim_records"],"reopen with ordinary group packing")
                data["cleaner"]["reopened"] = info["pack_reclaim_records"]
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
    geometry = cli.add_mutually_exclusive_group()
    geometry.add_argument("--wrap",action="store_true",help="use smaller namespaces with scaled, packed cleaning")
    geometry.add_argument("--append-test",choices=("control","packed","small","expanded","sparse"),
                          help="compare append packing or check a larger sparse acknowledgment run")
    geometry.add_argument("--cleaner",choices=("groups","records"),
                          help="compare whole groups and individual records on the smaller packed logs")
    geometry.add_argument("--spare",choices=("narrow","wide"),
                          help="vary free space at fixed packing settings and record socket polling gaps")
    cli.add_argument("--gap-cpu",action="store_true",help="bracket --spare gaps with owner thread CPU and record I/O")
    cli.add_argument("--timing",action="store_true",help="use the isolated packed timing build")
    cli.add_argument("--transport",action="store_true",help="also record NVMe/TCP send and receive calls")
    cli.add_argument("--poll-group",action="store_true",help="add NVMe/TCP calls and target epoll intervals")
    detail = cli.add_mutually_exclusive_group()
    detail.add_argument("--target-work",action="store_const",const=1,default=0,help="record work within long steps")
    detail.add_argument("--target-aio",dest="target_work",action="store_const",const=2,
                        help="also time io_submit and fsync inside submissions")
    cli.add_argument("--independent",action="store_true",help="serve eligible reads during a commit")
    args = cli.parse_args()
    check(args.out.suffix==".json" and not args.out.exists() and not args.out.with_suffix(".txt.gz").exists(),
          "choose a fresh .json output path")
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"use the private Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    os.sched_setaffinity(0,{9})
    with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
        progress = args.poll_group or args.target_work
        wire = args.transport or progress
        exercise(Path(folder),args.out,args.pilot,args.timing or wire,args.independent,wire,progress,
                 args.target_work,args.wrap,args.append_test,args.cleaner,args.spare,args.gap_cpu)
