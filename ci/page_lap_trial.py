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
BLOCKS = 512
NAMES = ("ring_async_commits","ring_async_extents","ring_async_reads","ring_async_writes",
         "ring_reclaim_read_pages","ring_reclaim_reused_pages","ring_scanned_extents",
         "ring_relocated_pages","ring_wraps","nvme_descriptor_commands","nvme_flush_commands",
         "nvme_data_commands","reclaim_by_page","reuse_reclaim_reads","coalesce_reclaim_reads")


def key(i):
    return i.to_bytes(8,"little")+bytes(range(248))


def value(i):
    return i.to_bytes(8,"little")*(1024 if i==10 else 16)


def run(root,seastar,by_page):
    from resume_capacity import kill, serve, target
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate(BLOCKS*4096)
    options = ["--ring","--word-index","--work-budgets","--nvme-stats","--async-reclaim",
               "--coalesce-reclaim","--coalesce-reclaim-reads","--reuse-reclaim-reads"]
    names = list(NAMES)
    if by_page:
        options.append("--reclaim-by-page")
        names.extend(["ring_page_extended_commits","ring_page_extra_extents"])
    with target(root,images,"live") as counts:
        with serve(1,*options,"--initialize","--ring-start-pct","75",limit=512,seastar=seastar) as (writer,client):
            for i in range(KEYS):
                check(client.set(key(i),value(i)),"failed seed")
            deadline = time.monotonic()+8
            while True:
                info = client.info()
                if info["ring_relocated_pages"]>=PAGES:
                    break
                check(time.monotonic()<deadline,"cleanup did not finish")
                time.sleep(.005)
            check(not info["storage_refusals"] and info["keys"]==KEYS,"unexpected write refusal")
            end = {k:info[k] for k in names}
            kill(writer)
        written = counts()["bytes_written"]
    original = [digest(k) for k in images]
    with target(root,images,"reopen") as counts:
        with serve(1,"--ring","--ring-start-pct","95",limit=512,seastar=not seastar) as (reader,client):
            check(client.dbsize()==KEYS,"wrong cold size")
            for i in range(KEYS):
                check(client.get(key(i))==value(i) and client.pttl(key(i))==-1,"incorrect cold record")
            kill(reader)
        cold = counts()["bytes_written"]
    check(not any(cold) and original==[digest(k) for k in images],"recovery wrote storage")
    return dict(writer_seastar=seastar,reader_seastar=not seastar,by_page=by_page,
                end=end,written=written,images=original,checked=KEYS,cold_writes=cold,
                binaries={n:digest(Path(n)) for n in ("towerd","towerd_seastar")})


if __name__=="__main__":
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"],"requires isolated Linux container")
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    for seastar in (False,True):
        for by_page in (False,True):
            with tempfile.TemporaryDirectory(dir="/dev/shm") as folder:
                print(json.dumps(run(Path(folder),seastar,by_page),sort_keys=True),flush=True)
