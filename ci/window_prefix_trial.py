# SPDX-License-Identifier: BUSL-1.1
"""Deliver each possible prefix of a depth-16 test batch and discard its replies."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import uuid

from desktop_path import ROOT
from durable_report import check
from replay_trial import digest

DEPTH = 16
LANES = DEPTH+1
KEYS = LANES*2


def schedule():
    # The first socket delivers all 16 requests, the last delivers none.
    # A and B alternate so several attempted writes to each ID can vanish
    # from the final population even when every request was committed.
    return [[(lane+LANES*(j%2),lane+LANES*j+1) for j in range(DEPTH)] for lane in range(LANES)]


def key(k):
    return k.to_bytes(8,"little")+bytes(range(248))


def run(root,seastar):
    from compact_collision import OPTIONS
    from network import Client, encode
    from resume_capacity import env, kill, serve, target
    from sparse_epochs import payload, state, verify_population, version_width

    def data(k,v):
        return payload(k,v)[:version_width(k)]

    attempts = schedule()
    images = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(2048*4096)
    pending = {}
    expected = [0]*KEYS
    with target(root,images,"live"):
        with serve(1,*OPTIONS,"--initialize","--word-index","--pack-appends",
                   limit=64,seastar=seastar) as (writer,client),ExitStack() as stack:
            for k in range(KEYS):
                check(client.set(key(k),data(k,0)),"load failed")
            before = client.info()
            for lane,writes in enumerate(attempts):
                conn = Client(6380)
                stack.callback(conn.close)
                check(conn("AUTH",env["TOWER_PASSWORD"])==b"+OK","test connection failed")
                for k,v in writes:
                    pending.setdefault(k,[]).append(v)
                delivered = writes[:DEPTH-lane]
                for k,v in delivered:
                    expected[k] = v
                conn.socket.sendall(b"".join(encode("SET",key(k),data(k,v)) for k,v in delivered))
                # Leave all replies unread. A separate observer can tell
                # when the known prefix is visible before the forced exit.
            deadline = time.monotonic()+10
            while any(client.get(key(k))!=data(k,v) for k,v in enumerate(expected)):
                check(time.monotonic()<deadline,"prefix did not become visible")
            after = client.info()
            published = sum(after[k]-before[k] for k in ("async_commits","joined_sets"))
            check(not after["storage_refusals"] and published==sum(range(LANES)),"missing test SET")
            kill(writer)
    original = [digest(path) for path in images]
    with target(root,images,"cold") as media:
        with serve(1,"--ring",limit=64,seastar=not seastar) as (reader,client),state(root) as db:
            recovery = verify_population(client,db,KEYS,pending,attempts=attempts)
            check(recovery["pending_observed"]==[[k,v] for k,v in enumerate(expected)] and
                  recovery["pending_published"]==published,"wrong recovered prefix")
            kill(reader)
        writes = media()["bytes_written"]
    check(not any(writes) and original==[digest(path) for path in images],"recovery changed storage")
    return dict(writer_seastar=seastar,reader_seastar=not seastar,delivered=published,
                images=original,cold_writes=writes,verification=recovery,
                binaries={k:digest(Path(k)) for k in ("towerd","towerd_seastar")})


if __name__=="__main__":
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"requires isolated Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    for runtime in (False,True):
        with tempfile.TemporaryDirectory(dir="/dev/shm") as root:
            print(json.dumps(run(Path(root),runtime),sort_keys=True),flush=True)
