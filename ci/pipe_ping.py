# SPDX-License-Identifier: BUSL-1.1
"""Paired local and remote mTLS controls for the private pipeline fixture."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile

from durable_report import check
import wire_hosts

SECONDS = 5
HALF = [(rate,width,side) for rate,width,first in
        ((4000,0,0),(16000,0,1),(4000,1024,1),(4000,8192,0))
        for side in (first,1-first)]
ORDER = HALF+HALF[::-1]


def measure(args,rate,width):
    root = args.certs
    command = ["taskset","-c","0,1","./latency_scratch","--probe","get" if width else "ping",
               "--poll-workers","2","--tls",args.host,root/"server-ca.crt",root/"client.crt",
               root/"client.key","6502","20",str(rate),str(SECONDS)]
    if width:
        command += ["128",str(width)]
    result = subprocess.check_output(command,timeout=25,text=True)
    return dict(binary=sha256(Path("latency_scratch").read_bytes()).hexdigest(),output=result)


def serve(args,stack):
    from network_trial import process
    root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
    env = dict(os.environ,TOWER_SERVER_PEM=str(args.certs/"server.pem"),
               TOWER_CLIENT_CA=str(args.certs/"client-ca.crt"))
    command = ["taskset","-c","2,4,6,8","./towerd","--file",root/"db","--pages","4096",
               "--keys","1024","--cache-mib","16","--reactor","--shards","4","--rotate-accept",
               "--adaptive-wake","--poll-us","250","--mtls-pending","32","--mtls-bind",args.host,
               "--port","6502"]
    db = stack.enter_context(process(command,env=env,stdout=subprocess.PIPE))
    check(f"ready mtls://{args.host}:6502 ".encode() in db.stdout.readline(),"server startup")


def execute(args):
    from peer_trial import channel
    server = args.role == "server"
    with ExitStack() as stack:
        if server:
            serve(args,stack)
        link = channel(args,stack,1)
        stream = stack.enter_context(link.makefile("rb"))
        if server:
            kernels = wire_hosts.preflight(link,stream)
            binary = sha256(Path("towerd").read_bytes()).hexdigest()
        else:
            wire_hosts.announce(link,stream,secrets.token_bytes(32))
        for i,(rate,width,remote) in enumerate(ORDER,1):
            signal = f"{i} {rate} {width} {remote}\n".encode()
            if server:
                link.sendall(signal)
                data = json.loads(stream.readline(4096)) if remote else measure(args,rate,width)
                print(json.dumps(dict(trial=i,kernels=kernels,remote=remote,rate=rate,width=width,
                                      server_binary=binary,**data),separators=(",",":")),flush=True)
            else:
                check(stream.readline(64) == signal,"different control order")
                if remote:
                    link.sendall(json.dumps(measure(args,rate,width)).encode()+b"\n")
        if server:
            link.sendall(b"OK\n")
        else:
            check(stream.readline(16) == b"OK\n","missing final acknowledgement")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role",choices=("server","client"))
    cli.add_argument("host")
    cli.add_argument("certs",type=Path)
    args = cli.parse_args()
    wire_hosts.private_endpoint(args.host,"pcie-pipeline")
    check(os.environ.get("TOWER_PASSWORD"),"missing benchmark password")
    execute(args)
