# SPDX-License-Identifier: BUSL-1.1
"""Stop a disposable four-owner server in a selected SET or relocation."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from resume_capacity import HOST, env, target
from allocator_trial import OPTIONS
import relocation
from cut_replay import KEYS, TOTAL, cases, compare, outcome, read_client, selection, verify
from cycle_ledger import key, layout
from durable_report import check
from owner_watch import sealed_recording
from pcie_trace import REQUEST
from spdk_group import command, serve
from tls import certificates


def check_guards():
    """Reject invalid inputs before attaching to a test target."""
    cmd = command(4, "--initialize", "--ring", "--mtls-bind", HOST, "--port", "6502",
                  "--trace-owners", "--request-watch-fd", "7", scratch={"pci":None})
    cmd[3] = "./towerd_cuts"

    def refused(args, message, **options):
        proc = subprocess.run(args,capture_output=True,env=dict(env,**options),timeout=10)
        check(proc.returncode == 1 and message in proc.stderr, "unexpected interruption guard result")

    refused(cmd,b"missing test interruption point")
    for point,slot,reason in (("1?","37143",b"invalid test interruption point"),
                              ("0","37143",b"unexpected test publication"),
                              ("1","5",b"unexpected test publication")):
        refused(cmd,reason,TOWER_TEST_CUT_POINT=point,TOWER_TEST_CUT_SLOT=slot)
    refused([arg for arg in cmd if arg != "--initialize"],b"requires the local NVMe/TCP")
    refused([arg.replace("trsvcid:4420","trsvcid:4421") for arg in cmd],b"requires the local NVMe/TCP")
    refused(["./latency_cuts","6502","1","100","1","100"],b"publication witness requires")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def restart(db, versions, pending):
    recovered = [None]*KEYS
    counts = []
    for owner in range(4):
        ids = [i for i,o in enumerate(layout(KEYS)) if o == owner]
        for j in range(0,len(ids),32):
            group = ids[j:j+32]
            got = db.mget([key(i) for i in group])
            for i, data in zip(group, got, strict=True):
                recovered[i] = compare(i, data, versions, pending)
        counts.append(len(ids))
    return counts, recovered


def trial(path, root, slot, point, pages):
    path.mkdir()
    position = 1 if pages == 2 else 2
    scratch = dict(slot=53+position, region=f"rotate-{position}", serial="TOWER0001", pci=None)
    config = dict(scratch=scratch, mtls=(HOST,root), limit=16384, startup=120)
    options = list(OPTIONS)
    options[options.index("--ring-start-pct")+1] = "93"
    options.extend(["--scale-reclaim", "--pack-reclaim"])
    cmd = ["taskset", "-c", "10,11", "./latency_cuts", "--trace-requests",
           "--churn-ms", "100", "--windows-gaps", "--poll-workers", "2",
           "--tls", HOST, root/"server-ca.crt", root/"client.crt", root/"client.key",
           "6502", "20", "16000", "60", str(KEYS)]
    with sealed_recording(TOTAL*REQUEST.size) as fd, (path/"server.log").open("xb") as errors:
        with serve(4, "--initialize", *options, request_fd=fd,
                   cut=(slot,point,errors), **config) as (proc, db):
            before = db.info()
            check(before["keys"] == before["scratch_pcie"] == 0 and
                  before["scratch_descriptor_pages"] == pages, "wrong fixture")
            run = subprocess.run(cmd,env=env,capture_output=True,timeout=360)
            (path/"client").write_bytes(run.stdout)
            (path/"client.log").write_bytes(run.stderr)
            check(run.returncode == 1 and b"benchmark request failed" in run.stderr and
                  b"TLS " in run.stderr and proc.wait(10) == 80+point, "unexpected interruption")
    markers = [line.split()[1:] for line in (path/"server.log").read_bytes().splitlines()
               if line.startswith(b"CUT ")]
    check(len(markers) == 1 and list(map(int,markers[0][:2])) == [slot,point], "missing cut marker")
    lanes, versions, pending = read_client(run.stdout)
    time.sleep(.12)
    marker = list(map(int,markers[0][2:]))
    if slot == relocation.SLOT:
        relocation.capture(path,root/"disk0",pages)
        media = relocation.inspect(path,pages,marker)
    start = time.monotonic_ns()
    # Reopen using the ordinary scratch executable without the cut hook,
    # without --initialize, and with no client-side retry of pending SETs.
    with serve(4, "--ring", **config) as (_, db):
        after = db.info()
        reopen = time.monotonic_ns()-start
        check(after["scratch_descriptor_pages"] == pages and after["cache_mib"] == 0
              and after["commit_generations"] >= KEYS, "unexpected reopened layout")
        owners, recovered = restart(db, versions, pending)
    result = dict(slot=slot, point=point, pages=pages, marker=marker,
                  lanes=lanes, checked=owners, generations=after["commit_generations"], reopen_ns=reopen,
                  state=selection(versions,pending,recovered),
                  logs={name:digest(path/name) for name in ("server.log","client","client.log")})
    if slot == relocation.SLOT:
        result["media"] = media
        result["target"] = relocation.verify(result,versions,pending,recovered)
    else:
        result["target"] = outcome(slot,point,versions,pending,recovered)
    verify(result,(slot,point,pages))
    (path/"verified").write_text(json.dumps(result,separators=(",",":"))+"\n")
    print(path.name, sum(l[2] for l in lanes), "acknowledged", len(pending), "pending", result["target"],
          sum(owners), "checked", result["state"]["missing_checked"], "original versions", flush=True)


def run(folder, first, last, moves=False):
    check_guards()
    os.sched_setaffinity(0,{9})
    folder.mkdir(exist_ok=True)
    order = list(cases(moves))
    if last is None:
        last = len(order)
    check(1 <= first <= last <= len(order), "wrong case range")
    for number in range(first,last+1):
        slot, point, pages = order[number-1]
        path = folder/f"{number:02d}-{slot}-{point}-{pages}"
        with tempfile.TemporaryDirectory() as name:
            root = Path(name)
            certificates(root)
            images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
            for i,image in enumerate(images):
                with image.open("xb") as f:
                    f.truncate(128 << 30 if i == 0 else 64*4096)
            with target(root, images, 0):
                trial(path,root,slot,point,pages)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    cli.add_argument("--first", type=int, default=1)
    cli.add_argument("--last", type=int)
    cli.add_argument("--relocation", action="store_true", help="interrupt the cleaner moving key 16997")
    args = cli.parse_args()
    run(args.out,args.first,args.last,args.relocation)
