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
from packed_capacity_trial import settle, snapshot
from replay_trial import digest

sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]


def resident(proc):
    fields = {}
    for line in Path(f"/proc/{proc.pid}/status").read_text().splitlines():
        if line.startswith(("VmRSS:", "VmHWM:")):
            name,n,unit = line.split()
            check(unit=="kB","unknown process memory units")
            fields[name[:-1]] = int(n)*1024
    check(0<fields["VmRSS"]<=fields["VmHWM"],"invalid server memory sample")
    return fields


def cut(proc,writer,log,seconds,observed=None,memory=None):
    limit = time.monotonic()+600
    previous = gap_at = time.monotonic_ns()
    gap = 0
    with Path(log.name).open("rb") as observations:
        while True:
            offset = observations.tell()
            line = observations.readline()
            if observed is not None:
                now = time.monotonic_ns()
                if now-previous>gap:
                    gap,gap_at = now-previous,previous
                previous = now
                if line.endswith(b"\n") and line.startswith((b"PRELOAD ",b"WINDOW ")):
                    # Independent observer on CPU 9. These timestamps
                    # describe when output was seen, never a request RTT.
                    observed.append([now,time.time_ns(),gap_at,gap])
                    gap = 0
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
    if memory is not None:
        memory["stopped"] = resident(writer)
    writer.kill()
    check(writer.wait(10)==-signal.SIGKILL,"expected process loss")


def publication(info,policy):
    check(info["join_reclaim_set"]==(policy!="separate") and info["pack_reclaim_set"]==(policy=="shared")
          and info["pack_reclaim_records"] and info["pack_appends"],"unexpected publication policy")
    names = ["async_commits","joined_sets","mset_commits","mset_pages","ring_async_commits",
             "ring_packed_pages_saved","ring_repack_splits","ring_repack_shrunk_pages"]
    if policy!="separate":
        names.extend(["reclaim_sets","reclaim_set_probes"])
    if policy=="shared":
        names.append("ring_packed_sets")
    return [{k:info[f"reactor_{i}_{k}"] for k in names} for i in range(4)]


def cleanup_stats(info,window):
    settings = dict(reclaim_by_page=int(window=="pages"),reuse_reclaim_reads=int(window!="four"),
                    wide_reclaim=0,coalesce_reclaim=1,coalesce_reclaim_reads=1,nvme_stats=1)
    check(all(info[k]==v for k,v in settings.items()),"wrong cleanup controls")
    if "nvme_poll_stats" in info:
        settings["nvme_poll_stats"] = info["nvme_poll_stats"]
    names = ["ring_async_reads","ring_async_reads_saved","ring_async_extents","ring_async_writes",
             "ring_reclaim_read_pages","ring_reclaim_reused_pages","ring_limit_hits"]
    if window=="pages":
        names.extend(["ring_page_extended_commits","ring_page_extra_extents"])
    owners = []
    for i in range(4):
        prefix = f"reactor_{i}_"
        values = {k[len(prefix):]:v for k,v in info.items() if k.startswith(prefix+"nvme_")}
        values.update({k:info[prefix+k] for k in names})
        owners.append(values)
    return dict(settings=settings,owners=owners)


def preload_stats(proc,log,client,window,keys):
    # PRELOAD is flushed before the timed sockets connect and the 300 ms
    # start delay. Read through a separate file description on CPU 9.
    deadline = time.monotonic()+600
    with Path(log.name).open("rb") as stream:
        while True:
            pos = stream.tell()
            line = stream.readline()
            if line.startswith(b"PRELOAD ") and line.endswith(b"\n"):
                break
            check(proc.poll() is None and time.monotonic()<deadline,"missing preload")
            if not line.endswith(b"\n"):
                stream.seek(pos)
                time.sleep(.002)
    info = client.info()
    check(info["keys"]==keys,"incomplete preload")
    return cleanup_stats(info,window)


def compare_scans(root,journal,client,device,result,large,order=None):
    from continuous import audit
    from native_scan import sparse
    from resume_capacity import HOST, env
    from functools import partial
    result["verifier"] = digest(Path("live_verify"))
    options = argparse.Namespace(host=HOST,port=6502,certs=root,native_verifier=Path("live_verify"))
    # The writer and workload client are gone. Let verification use the
    # same four available CPUs for both implementations on every pass.
    os.sched_setaffinity(0,{9,10,11,12})
    os.environ["TOWER_PASSWORD"] = env["TOWER_PASSWORD"]
    result["startup_io"] = before = device()
    result["scans"] = []
    forward = (0,1,4) if result["plan"]["keys"]==65536 else (0,1,4,8,16,32,64)
    if order is None:
        order = (4,0) if large else forward+forward[::-1]
    for workers in order:
        options.verify_workers = workers
        stats = dict(workers=workers)
        start = time.monotonic_ns()
        summary = audit(journal,client,scratch=root,report=lambda row:None,stats=stats,
                        native=partial(sparse,options) if workers else None)
        stats["total_ns"] = time.monotonic_ns()-start
        after = device()
        check(after["bytes_written"]==[0]*4,"unexpected write during recovery")
        check(summary==result.setdefault("verification",summary),"different recovery decisions")
        for field in ("num_read_ops","bytes_read"):
            stats[field] = [b-a for a,b in zip(before[field],after[field],strict=True)]
        result["scans"].append(stats)
        before = after
        print("SCAN",workers,summary["checked"],stats["elapsed_ns"],sum(stats["bytes_read"]),flush=True)


def compare_paired(root,journal,client,device,result,baseline,ready,enabled,workers,trim):
    def delta():
        current = device()
        return {k:[b-a for a,b in zip(values,current[k],strict=True)] for k,values in baseline.items()}

    # New process and empty page cache on each pass. Only the read-only
    # target is shared. Account for its cold replay traffic separately.
    run = dict(plan=result["plan"],ready_ns=ready,enabled=enabled)
    compare_scans(root,journal,client,delta,run,False,(workers,))
    for field in ("verification","verifier"):
        check(result.setdefault(field,run[field])==run.pop(field),"different scan outcome or binary")
    del run["plan"]
    info = client.info()
    check(info["async_mget"]==int(enabled),"different read policy")
    run["read"] = delta()
    if enabled:
        fields = ("mgets","mget_paired","mget_reads","mget_shared","mget_collisions","gets_during_mget")
        if trim is not None:
            check(info["sector_gets"]==int(trim),"unexpected sector policy")
            run["sector_gets"] = trim
            fields += ("mget_read_bytes","mget_trimmed_reads","mget_bytes_saved")
            if trim:
                fields += ("get_sector_bytes","trimmed_gets","get_bytes_saved")
        run["counters"] = {k:[info[f"reactor_{i}_{k}"] for i in range(4)] for k in fields}
        check(run["counters"]["mget_paired"]==run["scans"][0]["owners"]["batches"],
              "not all batches used asynchronous reads")
    result.setdefault("passes",[]).append(run)


def wait_for_drain(proc,writer,seconds,stop):
    """On deadline stop the disposable writer first so the client can seal its prefixes."""
    begin = time.monotonic_ns()
    try:
        return proc.wait(seconds),None
    except subprocess.TimeoutExpired:
        elapsed = time.monotonic_ns()-begin
        stop(writer)
        # Allow the client to report every confirmed prefix and pending
        # command. It can also have finished just as the deadline fired.
        status = proc.wait(60)
        check(status in (0,4),"missing client ledger after drain timeout")
        return status,dict(limit_s=seconds,elapsed_ns=elapsed,status=status)


def exercise(root,*,out,p,pages,pilot,continuous,drain,policy,depth,window,
             comparison,large,paired,sectors,ten_million,pack_window=False,poll_stats=False,
             drain_timeout=900):
    # Plan's dependencies prepend tests, which has another route_capacity.py.
    sys.path.insert(0,str(ROOT/"ci"))
    from resume_capacity import HOST, certificates, env, four_controllers, kill, serve, target
    from sparse_epochs import audit, write
    pipeline = {"depth":depth} if depth else {}
    if continuous:
        from continuous import arguments, audit, write
    out.mkdir()
    result = dict(plan=asdict(p),pages=pages,binaries={k:digest(Path(k)) for k in ("latency","towerd")})
    sector = 512 if sectors else 4096
    if sectors:
        result["sector_bytes"] = sector
    if ten_million:
        result["memory"] = {}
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
    writing = ["--pack-appends","--pack-reclaim-records"]
    if window:
        result["cleanup_window"] = window
        writing.extend(["--coalesce-reclaim-reads","--nvme-poll-stats" if poll_stats else "--nvme-stats"])
        if window!="four":
            writing.append("--reuse-reclaim-reads")
        if window=="pages":
            writing.append("--reclaim-by-page")
            if pack_window:
                writing.append("--pack-reclaim-window")
    if policy:
        result["policy"] = policy
        if policy!="separate":
            writing.append("--pack-reclaim-set" if policy=="shared" else "--join-reclaim-set")
    journal = out/"epochs"
    result["completed"] = []
    result["cut_second"] = 1 if pilot else 3
    if continuous:
        result["cut_second"] = 0 if drain else (p.epochs-1)*p.seconds+result["cut_second"]
        if not pilot and not drain:
            result["observed"] = []
    with target(root,images,"write",sector=sector) as device:
        with serve(4,"--initialize",*options,*writing,
                   "--ring-start-pct","90",**settings) as (writer,client):
            if window:
                info = client.info()
                result["initial_io"] = cleanup_stats(info,window)
                check(info.get("nvme_poll_stats",0)==int(poll_stats),"incorrect poll timing mode")
                if window=="pages":
                    check(info["pack_reclaim_window"]==int(pack_window),"incorrect packing mode")
                result["initial_device"] = device()
            if policy and not drain:
                # A killed writer has no final INFO. Confirm its actual
                # flags before traffic without sampling during the cut.
                info = client.info()
                publication(info,policy)
                result["startup"] = {k:info[k] for k in ("keys","join_reclaim_set","pack_reclaim_set",
                                      "pack_reclaim_records","pack_appends","ring_start_pct")}

            def run(index,prior,log):
                args = arguments(p,connection,**pipeline) if continuous else p.args(index,connection)
                cmd = ["taskset","-c","10,11","./latency",*args]
                print("START",index,flush=True)
                with subprocess.Popen(cmd,env=env,stdin=prior,stdout=log) as proc:
                    try:
                        if window:
                            result["loaded_io"] = preload_stats(proc,log,client,window,p.keys)
                            if ten_million:
                                result["memory"]["loaded"] = resident(writer)
                                print("LOADED",p.keys,result["memory"]["loaded"],flush=True)
                        if not drain and (continuous or index==p.epochs-1):
                            cut(proc,writer,log,result["cut_second"],result.get("observed"),result.get("memory"))
                        if drain and window:
                            status,timeout = wait_for_drain(proc,writer,drain_timeout,kill)
                            if timeout:
                                result["drain_timeout"] = timeout
                                result["cut_second"] = None
                                print("DRAIN TIMEOUT",timeout,flush=True)
                                return status
                        else:
                            status = proc.wait(900)
                    finally:
                        if proc.poll() is None:
                            kill(proc)
                if drain or (not continuous and index<p.epochs-1):
                    check(status==0,"early interruption")
                    info = client.info()
                    if policy:
                        info,result["settlement"] = settle(client,p.keys,info,trigger=90)
                        result["publication"] = publication(info,policy)
                        if window:
                            result["settled_io"] = cleanup_stats(info,window)
                            if window=="pages":
                                check(info["pack_reclaim_window"]==int(pack_window),"packing mode changed")
                                result["packing"] = dict(enabled=info["pack_reclaim_window"],owners=[
                                    [info[f"reactor_{i}_ring_{name}"] for name in
                                     ("repacked_windows","window_pages_saved")] if pack_window else [0,0]
                                    for i in range(4)])
                    result["completed"].append(snapshot(info))
                if drain:
                    kill(writer)
                return status

            def emit(row):
                print(json.dumps(row,sort_keys=True),flush=True)

            status = write(journal,p,client,run,scratch=root,report=emit,**pipeline)
            expected = result.get("drain_timeout",{}).get("status",0 if drain else 4)
            check(status==expected,"unexpected client outcome")
        result["written"] = device()
    result["images"] = [digest(path) for path in images]
    with target(root,images,"read",sector=sector) as device:
        order = (False,True,True,False)
        modes = [(enabled,32,None) for enabled in order] if paired else [(False,32,None)]
        if sectors:
            counts = (32,) if ten_million else (1,32)
            modes = [(True,n,trim) for n in counts for trim in order]
        if paired:
            result["target_start"] = device()
        for enabled,workers,trim in modes:
            flags = ["--async-mget"] if enabled else []
            if trim:
                flags.append("--sector-gets")
            baseline = device() if paired else None
            before = time.monotonic_ns()
            with serve(4,*options,"--ring-start-pct","95",*flags,**settings) as (proc,client):
                ready = time.monotonic_ns()-before
                recovered = snapshot(client.info())
                print("OPEN",ready,"async",enabled,"sector reads",trim,flush=True)
                result.setdefault("ready_ns",ready)
                check(result.setdefault("recovered",recovered)==recovered,"different recovered owners")
                if paired:
                    if ten_million:
                        opened = resident(proc)
                    compare_paired(root,journal,client,device,result,baseline,ready,enabled,workers,trim)
                    if ten_million:
                        result["passes"][-1]["memory"] = dict(opened=opened,verified=resident(proc))
                elif "drain_timeout" in result and Path("live_verify").is_file():
                    compare_scans(root,journal,client,device,result,False,(4,))
                elif comparison:
                    compare_scans(root,journal,client,device,result,large)
                else:
                    result["verification"] = audit(journal,client,scratch=root,report=lambda row:None)
                kill(proc)
        result["read"] = device()
    check(result["images"]==[digest(path) for path in images] and
          result["read"]["bytes_written"]==[0]*4,"reopen changed storage")
    with (out/"result.json").open("x") as f:
        json.dump(result,f,sort_keys=True,indent=2)
        f.write("\n")
    print("VERIFIED",result["verification"],flush=True)
    return 124 if "drain_timeout" in result else 0


def trial_options(argv=None):
    from sparse_epochs import Plan
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out",type=Path)
    cli.add_argument("--pilot",action="store_true")
    cli.add_argument("--continuous",action="store_true")
    cli.add_argument("--drain",action="store_true",help="kill after a complete continuous run")
    cli.add_argument("--drain-timeout",type=int,
                     help="deadline in seconds after preload for a drained cleanup run (default 900)")
    cli.add_argument("--pipeline-depth",type=int,choices=range(1,17))
    cli.add_argument("--page-policy",choices=("separate","joined","shared"))
    cli.add_argument("--reclaim-window",choices=("four","reuse","pages"))
    cli.add_argument("--pack-window",action="store_true")
    cli.add_argument("--poll-stats",action="store_true",help="measure NVMe command phases through idle")
    cli.add_argument("--compare-scans",action="store_true")
    reads = cli.add_mutually_exclusive_group()
    reads.add_argument("--paired-scans",action="store_true")
    reads.add_argument("--sector-scans",action="store_true")
    cli.add_argument("--large-scan",action="store_true")
    cli.add_argument("--ten-million",action="store_true",
                     help="load ten million mixed keys for four parallel sector scans")
    args = cli.parse_args(argv)
    check(not args.drain or args.continuous,"drain requires one continuous schedule")
    check(args.drain_timeout is None or (args.drain_timeout>0 and args.drain and args.reclaim_window),
          "drain deadline requires positive seconds and a drained cleanup run")
    check(not args.page_policy or args.continuous,"page comparison requires continuous arrivals")
    check(not args.pipeline_depth or args.continuous,"pipeline requires continuous arrivals")
    check(not args.reclaim_window or args.page_policy=="separate","cleanup comparison uses separate commits")
    check(not args.pack_window or (args.reclaim_window=="pages" and args.drain),
          "window packing comparison needs a drained page run")
    check(not args.poll_stats or (args.reclaim_window and args.drain),
          "poll timing requires a drained cleanup run")
    check(not args.compare_scans or args.continuous,"scan comparison needs continuous arrivals")
    paired = args.paired_scans or args.sector_scans
    check(not args.ten_million or (args.sector_scans and not args.pilot and not args.large_scan),
          "ten million keys require the full sector scan")
    check(not paired or (args.continuous and args.reclaim_window=="pages" and
                                    not args.compare_scans and not args.drain and args.pipeline_depth==16),
          "paired scans require a depth-16 interruption with page cleanup")
    check(not args.large_scan or (args.compare_scans and not args.drain and not args.pilot and
                                 args.reclaim_window=="pages"),"large scan needs page cleanup and interruption")
    if args.large_scan or args.ten_million:
        p,pages = Plan(10_000_000 if args.ten_million else 9437184,4,20),405504
    elif args.pilot:
        p,pages = Plan(65536,3,3),4608
    else:
        p,pages = Plan(1048576,3 if args.drain else 4,20 if args.page_policy else 90),45056
    return dict(out=args.out,p=p,pages=pages,pilot=args.pilot,continuous=args.continuous,
                drain=args.drain,policy=args.page_policy,depth=args.pipeline_depth,window=args.reclaim_window,
                comparison=args.compare_scans,large=args.large_scan,paired=paired,sectors=args.sector_scans,
                ten_million=args.ten_million,pack_window=args.pack_window,poll_stats=args.poll_stats,
                drain_timeout=args.drain_timeout or 900)


if __name__=="__main__":
    options = trial_options()
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"requires isolated Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    os.sched_setaffinity(0,{9})
    with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
        sys.exit(exercise(Path(folder),**options))
