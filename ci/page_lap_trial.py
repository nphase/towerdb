# SPDX-License-Identifier: BUSL-1.1
"""Drive the same one-lap relocation through both SPDK server runtimes."""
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

KEYS = 377
PAGES = 379
FULL_KEYS = 127
BLOCKS = 512
NAMES = ("ring_async_commits","ring_async_extents","ring_async_reads","ring_async_writes",
         "ring_reclaim_read_pages","ring_reclaim_reused_pages","ring_scanned_extents",
         "ring_relocated_pages","ring_wraps","nvme_descriptor_commands","nvme_flush_commands",
         "nvme_data_commands","reclaim_by_page","reuse_reclaim_reads","coalesce_reclaim_reads")


def key(i):
    return i.to_bytes(8,"little")+bytes(range(248))


def value(i,full):
    return i.to_bytes(8,"little")*(1024 if full or i==10 else 16)


def run(root,seastar,by_page,full):
    keys = FULL_KEYS if full else KEYS
    pages = 3*keys if full else PAGES
    options = ["--ring","--word-index","--work-budgets","--nvme-stats","--async-reclaim",
               "--coalesce-reclaim","--coalesce-reclaim-reads","--reuse-reclaim-reads"]
    names = list(NAMES)
    if by_page:
        options.append("--reclaim-by-page")
        names.extend(["ring_page_extended_commits","ring_page_extra_extents"])
    row = cross_read(root,seastar,keys,lambda i:value(i,full),options,names,
                     lambda info:info["ring_relocated_pages"]>=pages)
    return dict(row,by_page=by_page,full=full)


def cross_read(root,seastar,keys,payload,options,names,done):
    """Kill a single writer at the requested cleanup boundary and verify with the other runtime."""
    from resume_capacity import kill, serve, target
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(BLOCKS*4096)
    with target(root,images,"live") as counts:
        with serve(1,*options,"--initialize","--ring-start-pct","75",limit=512,seastar=seastar) as (writer,client):
            for i in range(keys):
                check(client.set(key(i),payload(i)),"failed seed")
            deadline = time.monotonic()+8
            while True:
                info = client.info()
                if done(info):
                    break
                check(time.monotonic()<deadline,"cleanup did not finish")
                time.sleep(.005)
            check(not info["storage_refusals"] and info["keys"]==keys,"unexpected write refusal")
            end = {k:info[k] for k in names}
            kill(writer)
        written = counts()["bytes_written"]
    original = [digest(k) for k in images]
    with target(root,images,"reopen") as counts:
        with serve(1,"--ring","--ring-start-pct","95",limit=512,seastar=not seastar) as (reader,client):
            check(client.dbsize()==keys,"wrong cold size")
            for i in range(keys):
                check(client.get(key(i))==payload(i) and client.pttl(key(i))==-1,"incorrect cold record")
            kill(reader)
        cold = counts()["bytes_written"]
    check(not any(cold) and original==[digest(k) for k in images],"recovery wrote storage")
    return dict(writer_seastar=seastar,reader_seastar=not seastar,
                end=end,written=written,images=original,checked=keys,cold_writes=cold,
                binaries={n:digest(Path(n)) for n in ("towerd","towerd_seastar")})


if __name__=="__main__":
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"requires isolated Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    for full in (False,True):
        for seastar in (False,True):
            for by_page in (False,True):
                with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
                    print(json.dumps(run(Path(folder),seastar,by_page,full),sort_keys=True),flush=True)
