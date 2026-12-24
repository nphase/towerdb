# SPDX-License-Identifier: BUSL-1.1
"""Disposable three-VM comparison. The target only exports a new tmpfs file."""
import argparse
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import uuid

from durable_report import check
import pipe_pair
import wire_hosts

# A private, empty test subnet. The firewall admits the database alone on
# the target ports. There are no options for physical namespaces or files.
DB = "10.77.0.2"
TARGET = "10.77.0.4"
ARMS = tuple(((f"cycle-nativeinlinepipe-isolated-{i}-58000-packed-{1+i//4}",8000,record,0,0),delay)
             for i,(record,delay) in enumerate(((True,0),(True,250),(False,250),(False,0),
                                                 (False,0),(False,250),(True,250),(True,0))))
MSS = (1420,8856,8856,1420,1420,8856,8856,1420)
SEGMENTS = tuple(((f"cycle-nativeinlinepipe-segments-{i}-58000-packed-{1+i//4}",*arm[1:]),0)
                 for i,(arm,_) in enumerate(ARMS))


def schedule(name):
    return SEGMENTS if name.startswith("cycle-nativeinlinepipe-segments-") else ARMS


SIZE = 280 << 30
NQN = "nqn.2025-01.io.towerdb:disposable-"


def target_route(serial):
    check(re.fullmatch("TWR[0-9a-f]{16}",serial),"expected disposable serial")
    return f"trtype:TCP adrfam:IPv4 traddr:{TARGET} trsvcid:4420 subnqn:{NQN}{serial}"


def schedstat(pid):
    # Only sample at the boundaries. Use task IDs locally, and never join
    # wall clocks on different machines.
    values = {}
    for f in Path(f"/proc/{pid}/task").glob("*/schedstat"):
        try:
            values[f.parent.name] = list(map(int,f.read_text().split()[:3]))
        except FileNotFoundError:
            pass
    return values


def scheduler(before,after):
    shared = before.keys() & after.keys()
    check(shared,"no common threads")
    return [sum(after[k][i]-before[k][i] for k in shared) for i in range(3)]


@contextmanager
def storage(root,serial,host):
    target_route(serial)
    check(host in (TARGET,"127.0.0.1") and root.parent == Path("/dev/shm"),"expected private RAM target")
    image = root/"scratch"
    with image.open("xb") as f:
        f.truncate(SIZE)
    sock = root/"rpc.sock"
    def rpc(*args):
        return subprocess.check_output(["rpc.py","-s",sock,*args],timeout=15)
    nqn = NQN+serial
    ident = uuid.uuid4()
    proc = subprocess.Popen(["/opt/spdk/build/bin/nvmf_tgt","--no-pci","--no-huge","-r",sock,
                             "-s","1024","-m","0x2"],stdout=sys.stderr)
    try:
        limit = time.monotonic()+20
        while not sock.is_socket():
            check(proc.poll() is None and time.monotonic() < limit,"target failed to start")
            time.sleep(.05)
        rpc("nvmf_create_transport","-t","TCP")
        rpc("bdev_aio_create",image,"scratch","4096")
        rpc("nvmf_create_subsystem",nqn,"-a","-s",serial)
        rpc("nvmf_subsystem_add_ns",nqn,"scratch","-u",str(ident),"-g",ident.hex,"-e",ident.hex[:16])
        rpc("nvmf_subsystem_add_listener",nqn,"-t","tcp","-a",host,"-s","4420")
        def sample():
            data = json.loads(rpc("bdev_get_iostat"))
            dev, = data["bdevs"]
            check(dev["name"] == "scratch" and not dev.get("io_error"),"target storage error")
            counters = {k:dev[k] for k in ("bytes_read","num_read_ops","bytes_written","num_write_ops",
                                           "read_latency_ticks","write_latency_ticks")}
            return dict(io=counters,hz=data["tick_rate"],threads=schedstat(proc.pid),ns=time.monotonic_ns())
        check(sample()["io"]["bytes_written"] == 0,"target already used")
        yield sample
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def control(role,certs,stack):
    from peer_trial import channel
    args = SimpleNamespace(role=role,host=TARGET,certs=certs)
    sock = channel(args,stack,0,port=6591)
    sock.settimeout(600)
    return sock,stack.enter_context(sock.makefile("rb"))


def target(certs,serial,salt,arms=ARMS):
    with tempfile.TemporaryDirectory(dir="/dev/shm") as d, storage(Path(d),serial,TARGET) as sample:
        for arm,_ in arms:
            with ExitStack() as stack:
                sock,stream = control("server",certs,stack)
                wire_hosts.announce(sock,stream,salt)
                check(stream.readline(128) == (arm[0]+"\n").encode(),"target schedule mismatch")
                before = sample()
                sock.sendall(b"START\n")
                check(stream.readline(12) == b"DONE\n","missing end marker")
                after = sample()
                check(before["hz"] == after["hz"],"target clock rate changed")
                row = dict(hz=after["hz"],ns=after["ns"]-before["ns"],
                           scheduler=scheduler(before["threads"],after["threads"]),
                           io={k:v-before["io"][k] for k,v in after["io"].items()})
                sock.sendall(json.dumps(row).encode()+b"\n")
                # Keep the target online until the cold recovery finishes.
                check(stream.readline(16) == b"VERIFIED\n","incomplete recovery")
                print("verified",arm[0],flush=True)


def server(args,serial,salt):
    from cycle_trial import run
    from spdk_group import env
    env["TOWER_PASSWORD"] = os.environ["TOWER_PASSWORD"]
    os.sched_setaffinity(0,{9})
    arms = SEGMENTS if args.segments else ARMS
    case,delay = next(pair for pair in arms if pair[0][0] == args.output.name)
    i = [c for c,_ in arms].index(case)+1
    args.output.mkdir(mode=0o700)
    scratch = dict(pci=None,serial=serial,trace=case[2],pipe_rate=case[1],
                   slot=121+i,region=f"pipe-{i:02}",rotation=512,read_polls=True,
                   probe_policy="early",cleaner_delay_us=delay,isolated=True)
    with ExitStack() as stack:
        sock,stream = control("client",args.certs,stack)
        kernels = wire_hosts.preflight(sock,stream)
        check(kernels["server"] == wire_hosts.marker(salt).hex(),"different trial challenge")
        def measure(path,db):
            sock.sendall((case[0]+"\n").encode())
            check(stream.readline(12) == b"START\n","target did not start")
            before = schedstat(db.pid)
            row = pipe_pair.measure(args,path,db)
            after = schedstat(db.pid)
            sock.sendall(b"DONE\n")
            row["target"] = json.loads(stream.readline(4096))
            row["target"]["kernel"] = kernels["client"]
            row["owner_scheduler"] = scheduler(before,after)
            check(row["kernels"]["server"] == kernels["server"] and
                  kernels["client"] not in row["kernels"].values(),"need three different kernels")
            return row
        row = run(args.output,measure,mtls=(DB,args.certs),scratch=scratch)
        check(row["checked"] == 58000 and not row["CAPACITY"]["refused"] and row["status"] == 0,
              "failed admission or recovery")
        (args.output/"verified").write_text(json.dumps(row,separators=(",",":"))+"\n")
        sock.sendall(b"VERIFIED\n")
        print("verified",case[0],row["GET"]["p99_ns"],row["GET_AHEAD"]["p99"],row["checked"],flush=True)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role",choices=("order","target","client","server"))
    cli.add_argument("certs",type=Path,nargs="?")
    cli.add_argument("output",type=Path,nargs="?")
    cli.add_argument("--segments",action="store_true",help="compare two client TCP MSS values")
    cli.add_argument("--control-arrivals",action="store_true",
                     help="also export client samples after untraced trials")
    args = cli.parse_args()
    if args.control_arrivals and args.role != "client":
        cli.error("--control-arrivals is a client option")
    arms = SEGMENTS if args.segments else ARMS
    if args.role == "order":
        print(*(c[0] for c,_ in arms))
        return
    args.host,args.read_polls = DB,True
    check(args.certs and (args.role == "server") == bool(args.output),"missing schedule settings")
    salt = (args.certs/"challenge").read_bytes()
    check(len(salt) == 32,"expected a fresh challenge")
    serial = "TWR"+salt[:8].hex()
    if args.role == "target":
        target(args.certs,serial,salt,arms)
    elif args.role == "client":
        pipe_pair.client(args,sequence=[c for c,_ in arms],salt=salt,
                         control_arrivals=args.control_arrivals or args.segments,
                         segment_sizes=MSS if args.segments else None)
    else:
        server(args,serial,salt)


if __name__ == "__main__":
    main()
