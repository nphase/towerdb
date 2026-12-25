# SPDX-License-Identifier: BUSL-1.1
"""Bracket long target steps with independent host observations."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

from durable_report import check
from host_probe import echo, record


def launch(folder,name,mode):
    root = Path(__file__).resolve().parents[1]
    for tool in ("latency","latency_packed","towerd","towerd_packed","tower_reads"):
        check((folder/"build"/tool).is_file(),"missing packed build")
    check(not any(folder.glob(name+".*")),"use a fresh recording name")
    cmd = ["docker","run","--rm","--init","-i","--network","none","--shm-size=5g",
           "-v",f"{root}:/src:ro","-v",f"{folder}/build:/bin-test:ro","-v",f"{folder}:/out",
           "-w","/bin-test","-e","LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib",
           "towerdb-allocator","python3","-B","/src/ci/packed_probe.py",name,"--guest",*mode]
    with subprocess.Popen(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE) as proc:
        data = record(proc)
    with (folder/(name+".host.json")).open("x") as f:
        json.dump(data,f,separators=(",",":"))
    print(name,len(data["samples"]),"host exchanges",flush=True)


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("name")
    cli.add_argument("--pilot",action="store_true")
    mode_select = cli.add_mutually_exclusive_group()
    mode_select.add_argument("--control",action="store_true")
    mode_select.add_argument("--aio",action="store_true")
    group = cli.add_mutually_exclusive_group(required=True)
    group.add_argument("--folder",type=Path)
    group.add_argument("--guest",action="store_true")
    args = cli.parse_args()
    check(args.name.isascii() and args.name.isalnum(),"use an alphanumeric name")
    mode = ["--pilot"] if args.pilot else []
    if args.guest:
        if not args.control:
            mode.append("--target-aio" if args.aio else "--target-work")
        echo([sys.executable,"-B","/src/ci/packed_capacity_trial.py",f"/out/{args.name}.json",*mode])
    else:
        if args.control:
            mode.append("--control")
        if args.aio:
            mode.append("--aio")
        launch(args.folder.resolve(),args.name,mode)
