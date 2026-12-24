# SPDX-License-Identifier: BUSL-1.1
"""Match serialized publications on four temporary TCP controllers."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import sys
import tempfile

from desktop_path import ROOT, digest
from durable_report import check
from owner_watch import sealed_recording
from versioned_queue import Queue

LIMIT = 1 << 21
RECORD = struct.Struct("<8Q")
STRIDE = (LIMIT+1)*RECORD.size
REQUEST = struct.Struct("<25Q")


class Timed(Queue):
    def configure(self, options, cmd, opts):
        opts = super().configure(options,cmd,opts)
        cmd[cmd.index("./latency")] = "./latency_commits"
        return dict(opts,request_fd=self.requests,write_fd=self.owner)

    def finish(self, info, result, root, folder):
        super().finish(info,result,root,folder)
        result["client_binary"] = digest(Path("latency_commits"))
        result["server_binary"] = digest(Path("towerd_commits"))
        result["target_binary"] = digest(Path("tower_writes"))
        result["writes"] = [{stage:[info[f"reactor_{i}_nvme_{stage}_{k}"]
                                    for k in ("commands","total_ns","max_ns","late","slow")]
                             for stage in ("data","descriptor","flush")} for i in range(4)]


def save(fd, offset, length, path):
    h = sha256()
    with path.open("xb") as f:
        while length:
            piece = os.pread(fd,min(length,1<<20),offset)
            check(piece,"incomplete write history")
            h.update(piece)
            f.write(piece)
            offset += len(piece)
            length -= len(piece)
    return h.hexdigest()


def launch(folder, seconds, control, *, capsule=None, timed=True):
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    from protect_group import run
    from cache_schedule import history
    up = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and up==["lo"] and sys.byteorder=="little",
          "expected the isolated Linux allocator container")
    os.sched_setaffinity(0,{9})
    folder.mkdir(mode=0o700)
    target = folder/"protect-pulse-1"
    if not timed:
        check(capsule is not None and not control,"plain run requires capsule settings")
        with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp:
            profile = Queue(True,False,priority=False,stream=True,pulse=True)
            run(Path(tmp),target,True,seconds,queue=profile,capsule=capsule)
        return
    # Size the request file for SETs only. Lane sequence numbers
    # include the intervening GETs, even when they missed a deadline.
    n = sum(history(8192,16,seconds*16000,512,90)[2].values())
    with sealed_recording(n*REQUEST.size) as req, sealed_recording(4*STRIDE) as clock:
        with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp:
            profile = Timed(True,False,owner=clock,requests=req,priority=False,stream=True,pulse=True)
            run(Path(tmp),target,True,seconds,queue=profile,write_clock=(clock,control),capsule=capsule)
        # Process exit, read-only reopen and verification all precede export.
        raw = folder/"raw"
        raw.mkdir()
        inputs = {"sets":save(req,0,n*REQUEST.size,raw/"sets")}
        for i in range(4):
            state,count,*_ = RECORD.unpack(os.pread(clock,RECORD.size,i*STRIDE))
            check(state==0 and 0<count<=LIMIT,"invalid final command state")
            name = f"owner{i}"
            inputs[name] = save(clock,i*STRIDE,(1+count)*RECORD.size,raw/name)
    meta = dict(seconds=seconds,control=control,inputs=inputs)
    (folder/"recording").write_text(json.dumps(meta,sort_keys=True)+"\n")
    print("SETs",n,"recorded",flush=True)


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder",type=Path)
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--control",action="store_true",help="delay every 1024th command on each controller")
    mode.add_argument("--pilot",action="store_true",help="five seconds without delay")
    args = cli.parse_args()
    launch(args.folder,5 if args.control or args.pilot else 270,args.control)
