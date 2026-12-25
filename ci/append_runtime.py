# SPDX-License-Identifier: BUSL-1.1
"""Check a packed log with the other runtime and a pre-option native reader."""
import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
import uuid

from desktop_path import ROOT
from durable_report import check
from replay_trial import digest

COUNT = 4096


def commands():
    # Every batch of 32 fits in a single frame, including header overhead.
    for op in ("MSETNX","MSET"):
        for start in range(0,COUNT,32 if op=="MSETNX" else 256):
            batch = {}
            for k in range(start,start+32):
                key = k.to_bytes(8,"little")+bytes(range(248))
                width = 8192 if k%128==0 else 512 if k%8==0 else 128
                batch[key] = (k.to_bytes(8,"little")+bytes([len(op)])*8)*(width//16)
            yield op,batch


def minimum(batch):
    # Try every legal partition in wire order, without a wrap.
    lengths = [20+len(k)+len(v) for k,v in batch.items()]
    best = [0]+[3*len(lengths)]*len(lengths)
    for start in range(len(lengths)):
        used = 0
        for j in range(start,len(lengths)):
            if used+16>4096:
                break
            used += lengths[j]
            if used>3*4096:
                break
            best[j+1] = min(best[j+1],best[start]+(used+4095)//4096)
    return best[-1]


def trial(root,seastar,previous):
    from resume_capacity import kill, serve, target
    from recovery_reads import scan

    images = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            f.truncate(8192*4096)
    options = dict(startup=40,limit=COUNT+256,allowed=(2,))
    known = {}
    pages = commits = 0
    with target(root,images,"load") as counters:
        with serve(1,"--initialize","--ring","--word-index","--pack-appends","--coalesce-mset",
                   seastar=seastar,**options) as (proc,client):
            for op,batch in commands():
                check(client.msetnx(batch) if op=="MSETNX" else client.mset(batch),"batch rejected")
                known.update(batch)
                pages += minimum(batch)
                commits += 1
            check(not client.msetnx({b"blocked":b"x",next(iter(known)):b"conflict"}),"condition ignored")
            info = client.info()
            check(info["pack_appends"]==1 and info["mset_commits"]==commits
                  and info["mset_pages"]==pages and client.dbsize()==len(known)==COUNT,
                  "unexpected load geometry")
            kill(proc)
        writes = counters()["bytes_written"]
        check(writes==[(pages+commits+1)*4096,0,0,0],"unexpected published bytes")
    image = digest(next(iter(images)))
    scans = []
    origin = Path.cwd()
    for i,reader in enumerate(("native" if seastar else "seastar","previous")):
        try:
            if reader=="previous":
                os.chdir(previous)
            with target(root,images,f"read{i}") as counters:
                with serve(1,"--ring",seastar=reader=="seastar",**options) as (proc,client):
                    info = client.info()
                    check(info.get("pack_appends",0)==0 and ("pack_appends" in info)==(reader!="previous")
                          and client.dbsize()==COUNT and client.get(b"blocked") is None,"incompatible reader")
                    checked = 0
                    for actual,expected in zip(scan(client,known),known.values(),strict=True):
                        check(actual==expected,"wrong byte after restart")
                        checked += 1
                    kill(proc)
                stats = counters()
                check(stats["bytes_written"]==[0]*4 and digest(next(iter(images)))==image,
                      "reader changed log")
                scans.append(dict(reader=reader,checked=checked,writes=stats["bytes_written"]))
        finally:
            os.chdir(origin)
    return dict(writer="seastar" if seastar else "native",pages=pages,commits=commits,
                writes=writes,scans=scans,image=image)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output",type=Path)
    parser.add_argument("--previous",type=Path,required=True,help="directory containing an earlier towerd")
    args = parser.parse_args()
    active = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
    check(Path("/.dockerenv").is_file() and active==["lo"] and not args.output.exists(),
          "use a private offline container and fresh output")
    sys.path[1:1] = [str(ROOT/"tests"),str(ROOT/"tools")]
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    previous = args.previous.resolve()
    result = dict(binaries=dict(towerd=digest(Path("towerd")),seastar=digest(Path("towerd_seastar")),
                                previous=digest(previous/"towerd")),runs=[])
    for seastar in (False,True):
        with tempfile.TemporaryDirectory(dir="/dev/shm") as root:
            result["runs"].append(trial(Path(root),seastar,previous))
    check(result["runs"][0]["image"]==result["runs"][1]["image"],"packed images differ between runtimes")
    with args.output.open("x") as f:
        json.dump(result,f,indent=2,sort_keys=True)
        f.write("\n")
    print("CHECKED",sum(s["checked"] for r in result["runs"] for s in r["scans"]))
