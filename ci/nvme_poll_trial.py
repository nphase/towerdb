# SPDX-License-Identifier: BUSL-1.1
"""Pause our isolated SPDK target, or hold TowerDB past verified target I/O."""
from contextlib import ExitStack, closing, contextmanager
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import time
import uuid

from desktop_path import ROOT
from durable_report import check
from replay_trial import digest


@contextmanager
def stopped(proc):
    proc.send_signal(signal.SIGSTOP)
    try:
        pid,status = os.waitpid(proc.pid,os.WUNTRACED)
        check(pid==proc.pid and os.WIFSTOPPED(status),"failed to stop fixture")
        yield
    finally:
        proc.send_signal(signal.SIGCONT)


def sample(info,owner,group):
    prefix = (f"reactor_{owner}_" if group else "")+"nvme_read_"
    check(info["nvme_stats"]==info["nvme_poll_stats"]==1,"missing poll counters")
    return {k[len(prefix):]:v for k,v in info.items() if k.startswith(prefix)}


def measure(proc,client,device,owner,group,key,value,hold):
    from network import encode, reply
    from spdk_group import connect
    with closing(connect()) as peer, ExitStack() as owner_pause:
        before = sample(client.info(),owner,group)
        initial = device()["num_read_ops"]
        with stopped(device.process):
            peer.socket.sendall(encode("GET",key))
            age = None
            if group:
                # Only a different owner can answer INFO during this read.
                deadline = time.monotonic()+2
                while True:
                    info = sample(client.info(),owner,group)
                    check(info["commands"]==before["commands"] and time.monotonic()<deadline,"missing pending GET")
                    if info["pending"]==1 and info["oldest_ns"]>=5_000_000:
                        age = info["oldest_ns"]
                        break
                    time.sleep(.001)
            else:
                time.sleep(.025)
            if hold:
                owner_pause.enter_context(stopped(proc))
            else:
                time.sleep(.025)
        post = 0
        if hold:
            # The server was already stopped when the target resumed.
            deadline = time.monotonic()+5
            while device()["num_read_ops"][owner]==initial[owner]:
                check(time.monotonic()<deadline,"no completed target read")
            done = time.monotonic_ns()
            time.sleep(.025)
            post = time.monotonic_ns()-done
            owner_pause.close()
        check(reply(peer.stream)==value,"incorrect delayed reply")
        end = sample(client.info(),owner,group)
        last = device()["num_read_ops"]
        return dict(hold=hold,post_ns=post,age=age,before=before,end=end,
                    ops=[b-a for a,b in zip(initial,last,strict=True)])


def run(root,n,seastar):
    from redis.exceptions import ReadOnlyError
    from recovery_reads import read_only_id
    from reactor_group import shard
    from resume_capacity import four_controllers, kill, serve, target
    images = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            f.truncate(4096*4096)
    options = dict(seastar=seastar,nvme_set=four_controllers(root) if n>1 else None)
    value = bytes(range(256))*32
    with target(root,images,"poll") as device:
        with serve(n,"--initialize","--ring","--nvme-poll-stats",**options) as (proc,client):
            owner = (client.info().get("reactor_owner",0)+1)%n
            key = next(str(k).encode() for k in range(200) if shard(str(k).encode(),n)==owner)
            check(client.set(key,value) and client.get(key)==value,"failed initial GET")
            trials = [measure(proc,client,device,owner,n>1,key,value,hold)
                      for hold in (False,True,True,False)]
            kill(proc)
    original = [digest(p) for p in images]
    with target(root,images,"cold") as device:
        with serve(n,"--ring","--read-only",**options) as (proc,client):
            meta = client.info()
            marker = read_only_id(meta)
            try:
                client.set(key,b"forbidden")
            except ReadOnlyError:
                pass
            else:
                raise ValueError("cold server accepted an overwrite")
            check("nvme_poll_stats" not in meta and "nvme_stats" not in meta and
                  client.get(key)==value and client.pttl(key)==-1,"cold replay failed")
            read_only_id(client.info(),marker)
            kill(proc)
        writes = device()["bytes_written"]
    check(writes==[0]*4 and original==[digest(p) for p in images],"cold replay changed storage")
    return dict(seastar=seastar,owners=n,owner=owner,trials=trials,cold_writes=writes,
                binary=digest(Path("towerd_seastar" if seastar else "towerd")),images=original)


if __name__=="__main__":
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"requires isolated Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    for n,seastar in ((1,False),(1,True),(4,False)):
        with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
            print(json.dumps(run(Path(folder),n,seastar),sort_keys=True),flush=True)
