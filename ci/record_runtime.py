# SPDX-License-Identifier: BUSL-1.1
"""Force four-extent packing boundaries on both runtimes, then verify cross-runtime reads."""
import argparse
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

GROUPS = ((3692,), (404,404,7788), (404,)*6, (404,)*6)
BLOCKS = 64
FIELDS = ("keys","pages_written","commit_generations","checkpoint_active_pages","checkpoint_retired_pages",
          "ring_gap_pages","ring_wraps","ring_async_commits","ring_relocated_pages","ring_packed_pages_saved",
          "ring_repack_splits","ring_repack_shrunk_pages","storage_refusals","key_limit_refusals")


def snapshot(client,records):
    info = client.info()
    check(info["pack_reclaim_records"]==int(records) and info["pack_reclaim"]==1
          and not info["pack_appends"] and not info["storage_refusals"] and not info["key_limit_refusals"],
          "unexpected packing mode or refusal")
    check(all((field in info)==records for field in FIELDS if field.startswith("ring_repack_")),
          "missing record packing counters")
    return {k:info.get(k,0) for k in FIELDS}


def checkpoint(client,records):
    start = snapshot(client,records)
    goal = start["checkpoint_retired_pages"]+start["checkpoint_active_pages"]-start["ring_gap_pages"]
    check(client.execute_command("TOWER.CHECKPOINT")==b"QUEUED","checkpoint refused")
    end = time.monotonic()+20
    while time.monotonic()<end:
        later = snapshot(client,records)
        if later["checkpoint_retired_pages"]>=goal:
            time.sleep(.1)
            if later==snapshot(client,records):
                return later
        time.sleep(.01)
    raise ValueError("checkpoint did not retire the source range")


def key(i):
    return i.to_bytes(8,"little")+bytes(range(248))


def trial(root,seastar,records):
    from resume_capacity import kill, serve, target
    from recovery_reads import scan

    images = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            f.truncate(576*4096)
    opts = dict(startup=45,limit=1024,allowed=(2,))
    flag = "--pack-reclaim-records" if records else "--pack-reclaim"
    expected = {}
    with target(root,images,"first") as stats:
        with serve(1,"--initialize","--ring","--ring-start-pct","95","--word-index",flag,
                   "--work-budgets","--async-probes","--async-reclaim","--coalesce-reclaim",
                   "--coalesce-mset",seastar=seastar,**opts) as (proc,client):
            for block in range(BLOCKS):
                for sizes in GROUPS:
                    group = {}
                    for n in sizes:
                        i = len(expected)
                        value = (i.to_bytes(8,"little")*1024)[:n-276]
                        expected[key(i)] = group[key(i)] = value
                    check(client.msetnx(group),"conditional insert rejected")
            start = snapshot(client,records)
            first = checkpoint(client,records)
            check(first["ring_relocated_pages"]==(5 if records else 6)*BLOCKS,"wrong packed width")
            # Touch the first record of the second extent, its previous
            # neighbor and one record from the second split of each block.
            for i in range(0,1024,16):
                replacement = bytes([i//16])*512
                check(client.set(key(i+1),replacement),"replacement rejected")
                expected[key(i+1)] = replacement
                if i%64==0:
                    check(client.delete(key(i))==1,"delete rejected")
                    check(client.set(key(i+10),b"temporary",px=100),"expiry rejected")
                    expected[key(i)] = expected[key(i+10)] = None
            time.sleep(.25)
            final = checkpoint(client,records)
            check(client.dbsize()==992 and final["keys"]==992,"unexpected live population")
            kill(proc)
        written = stats()["bytes_written"]
        check(written==[final["pages_written"]*4096,0,0,0],"wrong controller bytes")
    image = digest(next(iter(images)))
    with target(root,images,"second") as stats:
        with serve(1,"--ring","--ring-start-pct","95",seastar=not seastar,**opts) as (proc,client):
            info = client.info()
            check(not info["pack_reclaim"] and not info["pack_reclaim_records"] and
                  client.dbsize()==992,"wrong reader configuration")
            checked = 0
            for actual,want in zip(scan(client,expected),expected.values(),strict=True):
                check(actual==want,"wrong recovered bytes")
                checked += 1
            kill(proc)
        reopen = stats()["bytes_written"]
        check(not any(reopen) and digest(next(iter(images)))==image,"reader modified log")
    return dict(writer="seastar" if seastar else "native",reader="native" if seastar else "seastar",
                records=records,initial=start,first=first,final=final,written=written,image=image,
                reopen=reopen,checked=checked)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    args = parser.parse_args()
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"] and not args.output.exists(),
          "use a private offline container and fresh output")
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    result = dict(binaries={name:digest(Path(name)) for name in ("towerd","towerd_seastar")},runs=[])
    for seastar,records in ((False,False),(False,True),(True,True),(True,False)):
        with tempfile.TemporaryDirectory(dir="/dev/shm") as root:
            run = trial(Path(root),seastar,records)
            print(run["writer"],records,run["checked"],run["written"][0],flush=True)
            result["runs"].append(run)
    with args.output.open("x") as dest:
        json.dump(result,dest,indent=2,sort_keys=True)
        dest.write("\n")
