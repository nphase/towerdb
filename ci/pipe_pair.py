# SPDX-License-Identifier: BUSL-1.1
"""Paired 85/15 trials on separate Linux kernels and a disposable PCIe controller."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time

from durable_report import check
import wire_hosts

KEYS = 58000
SECONDS = 60
SUSTAIN_SECONDS = 240
# Rate, server recording, cache MiB per owner, first client's window.
PAIRS = ((4000,True,0,0), (8000,True,0,4), (16000,True,0,0),
         (16000,False,0,4), (16000,True,128,0))
LIMIT = 80 << 20
# Resume policy, publish verified overwrites during reads, start checks early.
POLICIES = {
    "queued": ("queued",False,False),
    "probes": ("probes",False,False),
    "scan": ("probe-scan",False,False),
    "publish": ("probes",True,False),
    "early": ("probes",True,True),
}


def probe_cases():
    # Reverse both the tracing order and the policy order in the second half.
    first = [(k,True) for k in POLICIES]+[(k,False) for k in reversed(POLICIES)]
    for half,sequence in enumerate((first,reversed(first)),1):
        for policy,record in sequence:
            name = f"cycle-nativeinlinepipe-check-{policy}-{int(record)}-{KEYS}-packed-{half}"
            yield (name,16000,record,0,0),policy


PROBE_CASES = dict(probe_cases())


def cases(sustain=False,probe_policies=False):
    check(not (sustain and probe_policies),"select one scratch schedule")
    if probe_policies:
        yield from PROBE_CASES
        return
    if sustain:
        for i,depth in enumerate((0,4,4,0)):
            label = f"cycle-nativeinlinepipe-long-16000-0-128-{depth}-{KEYS}-packed-{1+i//2}"
            yield label,16000,False,128,depth
        return
    for half in (1,2):
        for rate,record,cache,first in (PAIRS if half == 1 else reversed(PAIRS)):
            order = (first,4-first) if half == 1 else (4-first,first)
            for depth in order:
                label = f"cycle-nativeinlinepipe-{rate}-{int(record)}-{cache}-{depth}-{KEYS}-packed-{half}"
                yield label,rate,record,cache,depth


def schedule(args):
    if args.read_polls:
        return (case for case,policy in PROBE_CASES.items() if policy in ("queued","early"))
    return cases(args.sustain,args.probe_policies)


def command(host,certs,case,*,control_arrivals=False):
    _,rate,record,_,depth = case
    seconds = SUSTAIN_SECONDS if case in cases(True) else SECONDS
    capture = ["--trace-requests"] if record else ["--trace-arrivals"] if control_arrivals else []
    pipeline = ["--pipeline-depth",str(depth)] if depth else []
    return ["taskset","-c","0,1","./latency_scratch",*capture,"--churn-ms","100","--windows",
            "--arrival-depth",*pipeline,"--poll-workers","2","--tls",host,certs/"server-ca.crt",
            certs/"client.crt",certs/"client.key","6502","20",str(rate),str(seconds),str(KEYS)]


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def client(args, *, sequence=None, salt=None, control_arrivals=False, segment_sizes=None):
    from peer_trial import channel
    from network_trial import retransmits
    if salt is None:
        salt = secrets.token_bytes(32)
    executable = "latency_segments" if segment_sizes else "latency_scratch"
    binary = digest(executable)
    trials = schedule(args) if sequence is None else sequence
    for index,case in enumerate(trials):
        name = case[0]
        with ExitStack() as stack:
            link = channel(args,stack,0)
            link.settimeout(420)
            stream = stack.enter_context(link.makefile("rb"))
            check(stream.readline(128) == (name+"\n").encode(), "plan mismatch")
            wire_hosts.announce(link,stream,salt)
            begin = retransmits()
            start = time.monotonic_ns()
            cmd = command(args.host,args.certs,case,control_arrivals=control_arrivals)
            settings = None
            if segment_sizes:
                from isolated_hosts import MSS, SEGMENTS
                check(segment_sizes == MSS and control_arrivals and case == SEGMENTS[index][0],
                      "wrong segment trial")
                settings = dict(os.environ,TOWER_TEST_MSS=str(segment_sizes[index]))
                cmd[3] = "./"+executable
            result = subprocess.run(cmd,stdout=subprocess.PIPE,timeout=360,env=settings)
            data = result.stdout
            meta = dict(case=name,status=result.returncode,size=len(data),client_binary=binary,
                        client_retransmits=retransmits()-begin,elapsed_ns=time.monotonic_ns()-start,
                        log=sha256(data).hexdigest())
            if control_arrivals and not case[2]:
                meta["control_arrivals"] = 1
            check(result.returncode in (0,3) and 0 < len(data) <= limit(name), "client failed")
            link.sendall(json.dumps(meta).encode()+b"\n"+data)
            check(stream.readline(16) == b"OK\n", "incomplete transfer")
            print("sent",name,flush=True)


def limit(name):
    return 144 << 20 if name.startswith("cycle-nativeinlinepipe-segments-") else LIMIT


def measure(args,path,db):
    from peer_trial import channel
    from network_trial import retransmits,ticks
    with ExitStack() as stack:
        link = channel(args,stack,0)
        link.settimeout(420)
        stream = stack.enter_context(link.makefile("rb"))
        link.sendall((path.name+"\n").encode())
        kernels = wire_hosts.preflight(link,stream)
        before,cpu = retransmits(),ticks(db)
        start = time.monotonic_ns()
        row = json.loads(stream.readline(1024))
        check(row["case"] == path.name and 0 < row["size"] <= limit(path.name) and row["status"] in (0,3),
              "unexpected client result")
        data = stream.read(row["size"])
        check(len(data) == row["size"] and sha256(data).hexdigest() == row["log"], "short client recording")
        row.update(kernels=kernels,server_elapsed_ns=time.monotonic_ns()-start,
                   ticks=ticks(db)-cpu,hz=os.sysconf("SC_CLK_TCK"),server_retransmits=retransmits()-before,
                   server_binary=digest("towerd_polls" if args.read_polls else "towerd_scratch"),
                   route="mtls",tls=True)
        (path/"client").write_bytes(data)
        link.sendall(b"OK\n")
        return row


def fixture(case,args):
    sustain = case in cases(True)
    trials = list(cases(sustain,case in PROBE_CASES))
    i = trials.index(case)+1
    _,rate,record,cache,_ = case
    # Long runs reserve the cache fixture's first four slots. This
    # schedule cannot share a device with the earlier cache experiment.
    region = f"cache-{i}" if sustain else f"pipe-{i:02}"
    return dict(pci=args.scratch_pci,serial=os.environ["TOWER_SCRATCH_SERIAL"],rebind=args.scratch_rebind,
                trace=record,pipe_rate=rate,slot=(61 if sustain else 121)+i,region=region,rotation=512,
                sustain=sustain,read_polls=getattr(args,"read_polls",False),
                **({"probe_policy":PROBE_CASES[case]} if case in PROBE_CASES else {}),
                **({"cache":cache} if cache else {}))


def server(args):
    from cycle_trial import run
    from spdk_group import env
    check(re.fullmatch(r"[a-f0-9]{4}:[a-f0-9]{2}:[a-f0-9]{2}\.[0-7]",args.scratch_pci or "")
          and args.scratch_rebind and args.scratch_rebind.is_absolute() and args.scratch_rebind.is_file()
          and os.access(args.scratch_rebind,os.X_OK) and os.environ.get("TOWER_SCRATCH_SERIAL")
          and args.output, "dedicated scratch PCIe controller and rebind hook required")
    case, = [c for c in schedule(args) if c[0] == args.output.name]
    args.output.mkdir(mode=0o700)
    os.sched_setaffinity(0,{9})
    env["TOWER_PASSWORD"] = os.environ["TOWER_PASSWORD"]
    row = run(args.output,lambda path,db:measure(args,path,db),mtls=(args.host,args.certs),
              scratch=fixture(case,args))
    (args.output/"verified").write_text(json.dumps(row,separators=(",",":"))+"\n")
    check(row["checked"] == KEYS and not row["CAPACITY"]["refused"] and row["status"] == 0,
          "failed admission or recovery")
    print("verified",case[0],row["GET"]["p99_ns"],row["GET_AHEAD"]["p99"],row["checked"],flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role",choices=("order","server","client"))
    cli.add_argument("host",nargs="?")
    cli.add_argument("certs",type=Path,nargs="?")
    cli.add_argument("output",type=Path,nargs="?")
    cli.add_argument("--scratch-pci")
    cli.add_argument("--scratch-rebind",type=Path)
    modes = cli.add_mutually_exclusive_group()
    modes.add_argument("--sustain",action="store_true",
                          help="four 240 s controls on unused cache-1 through cache-4 regions")
    modes.add_argument("--probe-policies",action="store_true",
                          help="compare five read/write policies on unused pipe-01 through pipe-20 regions")
    modes.add_argument("--read-polls",action="store_true",
                       help="use towerd_polls in eight queued and early trials on unused pipe regions")
    args = cli.parse_args()
    if args.role == "order":
        print(*(case[0] for case in schedule(args)))
    else:
        check(args.host and args.certs and os.environ.get("TOWER_PASSWORD"), "missing test configuration")
        wire_hosts.private_endpoint(args.host,"pcie-pipeline")
        if args.role == "server":
            server(args)
        else:
            check(not args.scratch_pci and not args.scratch_rebind and not args.output, "client fixture")
            client(args)
