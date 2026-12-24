# SPDX-License-Identifier: BUSL-1.1
"""Check physical read accounting and compare startup of identical committed images."""
from functools import lru_cache
import json
from pathlib import Path
import sys

from compact_report import check, shard, table
from replay_trial import ORDER, PAGE, SINGLE

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/replay-depth.jsonl"
CUTS = ARCHIVE.with_name("replay-interrupted.jsonl")


@lru_cache(maxsize=2)
def distribution(n):
    counts = [0]*n
    tail = bytes(range(248))
    for k in range(196608 if n==4 else 8192):
        counts[shard(k.to_bytes(8,"little")+tail,n)] += 1
    return counts


def verify(row,n,depth,seastar,delay,*,interrupted=False):
    counts = [65536] if interrupted else distribution(n)
    changes = [(v+31)//32 for v in counts]
    expected_pages = 262144 if interrupted else 197120 if n==4 else 32768
    check(len(counts)==n and row["owners"]==n and row["geometry"]==expected_pages and
          row["depth"]==depth and row["seastar"] is seastar and row["delay_us"]==delay,
          "different owner layout, queue or runtime")
    check(row["counts"]==counts and row["keys"]==row["verified"]==sum(counts) and
          row["generation"]==n+sum((v+6)//7 for v in counts+changes),
          "different routed population, batch count or incomplete recovery")
    check(len(row["images"])==4 and len(set(row["binaries"]))==len(row["binaries"])==2 and
          all(len(bytes.fromhex(v))==32 for v in row["images"]+row["binaries"]),"invalid identity")
    check(len(row["replay"])==n and row["writes"]==[0]*4 and
          len(row["reads"])==len(row["read_bytes"])==4,"bad physical counters")
    extra = 0
    for i,(ops,size) in enumerate(zip(row["reads"],row["read_bytes"])):
        # The pinned SPDK target reads ten pages in three operations
        # per bdev on attach. The delay layer adds the same probes.
        layers = 1+int(i==0 and delay!=0)
        ops -= 3*layers
        size -= 10*PAGE*layers
        if i>=n:
            check(ops==size==0,"unused namespace received reads")
            continue
        ns,pages,windows,peak = row["replay"][i]
        check(0 < ns <= row["ready_ns"] and pages==3*(counts[i]+changes[i])
              and windows==(pages+31)//32 and peak==min(depth,windows),"bad replay window or time")
        # Rotate512 reads two guards, sixteen windows of descriptors,
        # two alternate descriptors at preflight and two at actual open.
        meta_ops,meta_pages = (21,518) if n==4 else (2,2)
        probes = ops-windows-meta_ops
        check(probes>=changes[i] and size==PAGE*(pages+meta_pages+3*probes),
              "missing full-key check or inconsistent physical read count")
        extra += probes-changes[i]
    return extra


def report(path=ARCHIVE):
    rows = iter(json.loads(line) for line in path.read_text().splitlines())
    builds = None
    sizes,group,runtimes = [],[],[]
    for n in (4,1):
        sequence = ([(d,False,0) for d in ORDER] if n==4 else
                    [(d,s,t) for t in (0,100) for d,s in SINGLE+SINGLE[::-1]])
        identity = None
        media = {}
        for i,(depth,seastar,delay) in enumerate(sequence,1):
            r = next(rows)
            extra = verify(r,n,depth,seastar,delay)
            builds = builds or r["binaries"]
            identity = identity or r["images"]
            check(r["images"]==identity and builds==r["binaries"],"binary or image changed")
            measured = (r["reads"],r["read_bytes"])
            check(measured==media.setdefault(delay,measured),"different physical workload")
            if i==1:
                sizes.append((n,r["keys"],sum((k+31)//32 for k in r["counts"]),r["generation"],
                              sum(x[1] for x in r["replay"]),sum(x[2] for x in r["replay"]),
                              extra,sum(r["reads"]),sum(r["read_bytes"])))
            elapsed = max(x[0] for x in r["replay"])
            times = (f"{elapsed/1e6:.2f}",f'{r["ready_ns"]/1e6:.2f}')
            if n==4:
                group.append((i,depth,*times,r["verified"]))
            else:
                runtimes.append((i,"Seastar" if seastar else "Native",delay,depth,*times,r["verified"]))
        check(next(rows)==dict(owners=n,identical=True,corrupt_refusals=1 if n==4 else 2),
              "damaged data or image comparison incomplete")
    check(next(rows,None) is None,"unexpected additional run")
    table(["Owners","Keys","Replaced","Generations","Scanned pages","Windows","Extra probes",
           "Target reads","Target bytes"],sizes)
    table(["Run","Depth","Slowest owner ms","Client ready ms","Verified"],group)
    table(["Run","Runtime","Added µs","Depth","Owner ms","Client ready ms","Verified"],runtimes)


def interrupted(path=CUTS):
    rows = iter(json.loads(line) for line in path.read_text().splitlines())
    runs = []
    identity = None
    for stopped in (False,True):
        cut,r = next(rows),next(rows)
        verify(r,1,8,not stopped,0,interrupted=True)
        observed = (r["images"],r["binaries"],r["reads"],r["read_bytes"])
        identity = identity or observed
        check(identity==observed and cut["stopped_seastar"] is stopped and
              cut["writes"]==[0]*4 and cut["windows"]==r["replay"][0][2] and
              100<=cut["observed"]<=cut["after"]<cut["windows"],"unconfirmed interruption")
        runs.append(("Seastar" if stopped else "Native",cut["observed"],cut["after"],cut["windows"],
                     "Native" if stopped else "Seastar",r["verified"]))
    check(next(rows)==dict(owners=1,identical=True,corrupt_refusals=2) and next(rows,None) is None,
          "missing final image comparison")
    table(["Stopped","Reads observed","After SIGKILL","Windows required","Recovered by","Verified"],runs)


if __name__=="__main__":
    if len(sys.argv)==3 and sys.argv[1]=="--interrupt":
        interrupted(Path(sys.argv[2]))
    elif sys.argv[1:]:
        report(Path(sys.argv[1]))
    else:
        report()
        interrupted()
