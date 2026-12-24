# SPDX-License-Identifier: BUSL-1.1
"""Exercise towerd_polls only on a fresh local SPDK RAM-backed TCP fixture."""
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import uuid

from resume_capacity import HOST, target
from cycle_trial import run
from durable_report import check
from pipe_pair import fixture, schedule, command
from qpair_clock import POLL
from pcie_trace import REQUEST
from route_trial import measure
from tls import certificates

RATE,SECONDS = 4000,3


def trial(output,index):
    os.sched_setaffinity(0,{9})
    os.environ["TOWER_SCRATCH_SERIAL"] = "TOWER0001"
    args = SimpleNamespace(scratch_pci=None,scratch_rebind=None,read_polls=True)
    cases = list(schedule(args))
    case = cases[index]
    delay = 400 if index in (1,7) else 0
    check(index in (0,1,6,7) and case[2],"expected a recorded calibration")
    path = output/case[0]
    path.mkdir(mode=0o700,parents=True)
    with tempfile.TemporaryDirectory(dir="/dev/shm") as d:
        root = Path(d)
        certificates(root)
        media = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
        for i,p in enumerate(media):
            with p.open("xb") as f:
                f.truncate(280<<30 if i == 0 else 262144)
        cmd = command(HOST,root,case)
        cmd[2] = "10,11"
        cmd[-3:-1] = [str(RATE),str(SECONDS)]
        with target(root,media,0,read_delay_us=delay):
            row = run(path,lambda folder,p:measure(folder,cmd,p,capacity=True,timeout=310),
                      mtls=(HOST,root),scratch=fixture(case,args))
        check(row["LOAD"]["completed"] == RATE*SECONDS and row["checked"] == 58000 and
              row["status"] == row["CAPACITY"]["refused"] == 0,"invalid calibration")
        # The recorder has room for the full minute. Only discard the
        # unused zero-filled suffix after verifying all three seconds.
        for name,size in (("requests.bin",REQUEST.size),("polls.bin",POLL.size)):
            end = RATE*SECONDS*size
            with (path/name).open("r+b") as f:
                f.seek(end)
                while data := f.read(1<<20):
                    check(not data.strip(b"\0"),"unexpected additional records")
                f.truncate(end)
        row["read_delay_us"] = delay
        (path/"verified").write_text(json.dumps(row)+"\n")
        print("checked",index,delay,row["checked"],flush=True)


if __name__ == "__main__":
    trial(Path(sys.argv[1]),int(sys.argv[2]))
