# SPDX-License-Identifier: BUSL-1.1
"""Save the resource samples paired with the owner socket timing stream."""
import gzip
import json
import os
import struct

from durable_report import check
from owner_watch import read_timing, snapshot
from replay_trial import digest
from spare_clock import HEADER, MAX, SECOND, STRIDE, header

CPU_ROW = struct.Struct("<10Q")
CPU_STRIDE = HEADER.size+CPU_ROW.size*MAX


def save_cpu(fd,watch,clock,path,data):
    """Run after the owner processes have exited and before restart."""
    origin = data["spare"]["origin"]
    duration = data["seconds"]*SECOND
    records = snapshot(watch,4,origin,duration,timing=True)
    bins = read_timing(watch,4,origin,duration,records)
    paired = []
    for i in range(4):
        n,*_ = header(os.pread(clock,HEADER.size,i*STRIDE))
        offset = i*CPU_STRIDE
        count,*_ = HEADER.unpack(os.pread(fd,HEADER.size,offset))
        check(count==n,"incomplete pairing with CPU samples")
        raw = os.pread(fd,count*CPU_ROW.size,offset+HEADER.size)
        check(len(raw)==count*CPU_ROW.size,"incomplete owner CPU data")
        paired.append(list(CPU_ROW.iter_unpack(raw)))
    with path.open("xb") as raw,gzip.GzipFile(filename="",mode="wb",fileobj=raw,mtime=0) as out:
        out.write(json.dumps(dict(cpu=paired,records=records,bins=bins),separators=(",",":")).encode("ascii"))
    data["spare"]["cpu_digest"] = digest(path)
