# SPDX-License-Identifier: BUSL-1.1
"""Bounded poll timing for repeated log turnover in the private four-owner fixture."""
import gzip
import os
import struct

from durable_report import check
from replay_trial import digest

HEADER = struct.Struct("<8Q")
ROW = struct.Struct("<6Q")
MAX = 1 << 17
STRIDE = HEADER.size+MAX*ROW.size
SECOND = 10**9
BUDGET = 250_000
SAMPLE = SECOND//10


def geometry(layout,pilot):
    check(layout in ("narrow","wide"),"unknown capacity")
    wide = layout=="wide"
    return (5120 if wide else 4608,5) if pilot else (179200 if wide else 171008,150)


def header(raw):
    count,lost,turns,last,returned,retired,*reserved = HEADER.unpack(raw)
    check(0<count<=min(MAX,turns) and not lost and not any(reserved)
          and last and returned and retired,"incomplete poll recording")
    return count,turns,last,retired


def save(fd,path,data):
    """Read only after server exit. Leave unused slots in the anonymous file."""
    with path.open("xb") as raw,gzip.GzipFile(filename="",mode="wb",fileobj=raw,mtime=0) as out:
        for i in range(4):
            offset = i*STRIDE
            block = os.pread(fd,HEADER.size,offset)
            count,_,_,_ = header(block)
            events = os.pread(fd,count*ROW.size,offset+HEADER.size)
            check(len(events)==count*ROW.size,"short poll recording")
            out.write(block)
            out.write(events)
    data["spare"]["digest"] = digest(path)


def validate(rows,bounds,final,first,last):
    """Require time coverage and monotone turnover on a single owner."""
    count,turns,end,retired = bounds
    check(len(rows)==count and rows[0][1]<first<last<end==rows[-1][1] and rows[-1][2]<=turns,
          "incomplete owner clock coverage")
    check(retired==final["ring_retired_pages"] and rows[-1][3:5]==
          (retired,final["ring_relocated_pages"]),"owner stopped before the final cleanup")
    previous = n = old = copies = 0
    for a,b,k,r,m,prior in rows:
        check(0<a<=b and previous<=a,"overlapping socket service")
        check(k>n and old<=prior<=r and copies<=m<=r and m-copies<=r-old
              and (b-a>=BUDGET or b-previous>=SAMPLE),"bad poll or retirement sample")
        previous,n,old,copies = b,k,r,m


def read(path,data):
    clock = data["spare"]
    first = clock["origin"]
    last = first+SECOND*data["seconds"]
    check(clock["begin"]+data["verified"]["preload"]["elapsed_ns"]<=first
          and last+data["verified"]["deadlines"]["drain_ns"]<=clock["end"]
          and digest(path)==clock["digest"],"schedule or socket recording does not match")
    owners = []
    with gzip.open(path,"rb") as stream:
        for final in data["loaded"]:
            bounds = header(stream.read(HEADER.size))
            rows = list(ROW.iter_unpack(stream.read(ROW.size*bounds[0])))
            validate(rows,bounds,final,first,last)
            owners.append([(a-first,b-first,k,r,m,prior) for a,b,k,r,m,prior in rows])
        check(len(owners)==4 and not stream.read(1),"unexpected owner data")
    return owners
