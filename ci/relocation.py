# SPDX-License-Identifier: BUSL-1.1
"""Check both physical copies of one acknowledged SET during log cleaning."""
from hashlib import sha256
import json
import struct
import sys
from pathlib import Path

# Keep analysis modules ahead of similarly named test drivers.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from durable_report import check
from pcie_image import CHECKSUM, IMAGE, PAGE, SLICE, crc32c, encoded, inside
from cycle_ledger import key_id, layout

SLOT = 9557
KEY = 16997
OWNER = 1
SPAN = SLICE//PAGE - 2
META = 512 * PAGE
HEADER = struct.Struct("<8s10Q")
SIZE = len(encoded(KEY,SLOT+1)) + 4


def capture(path, image, pages):
    # Read only the disposable target after the writer exits, before reopen.
    trial = {2:54, 512:55}[pages]
    base = (16 + 4*(trial-9))*4*SLICE
    with image.open("rb") as f, (path/"snapshot").open("xb") as out:
        f.seek(base + OWNER*SLICE)
        out.write(f.read(SLICE))
        f.seek(base + 4*SLICE + OWNER*META)
        out.write(f.read(META))
        check(out.tell() == SLICE + META, "short relocation snapshot")


def seal(data):
    return data + CHECKSUM.pack(crc32c(data))


def inspect(path, pages, marker):
    snapshot = (path/"snapshot").read_bytes()
    check(len(snapshot) == SLICE + META, "invalid snapshot length")
    body, meta = snapshot[:SLICE], snapshot[SLICE:]
    generations = {}
    trial = {2:54, 512:55}[pages]
    for i in range(512):
        data = meta[i*PAGE:(i+1)*PAGE]
        if data == bytes(PAGE):
            continue
        magic, g, head, used, size, total, count, owner, gap, region, width = HEADER.unpack_from(data)
        check((magic,size,total,count,owner,region,width) ==
              (b"TWRLAB01",32768,131072,4,OWNER,trial,pages) and g%pages == i
              and seal(data[:-4]) == data, "bad relocation descriptor")
        generations[g] = [head,used,gap,sha256(data).hexdigest()]
    g = marker[1]
    high = max(generations,default=0)
    check(high in (g,g+1) and sorted(generations) == list(range(high-pages+1,high+1))
          and g in generations, "unexpected physical generations")
    record = seal(encoded(KEY,SLOT+1))
    offsets = []
    pos = -1
    while (pos := body.find(record,pos+1)) >= 0:
        offsets.append(pos)
    return dict(snapshot=sha256(snapshot).hexdigest(), copies=offsets,
                prior=generations[g], committed=generations.get(g+1))


def locations(info, head, used, gap=0):
    # A ring can contain up to two unused pages at its physical end.
    return [pos for pos in info["copies"] if pos+SIZE <= SLICE-gap*PAGE
            and inside(pos,SIZE,head,used)]


def verify(row, versions, pending, recovered):
    point, pages = row["point"], row["pages"]
    check(key_id(SLOT,58000) == KEY and layout(58000)[KEY] == OWNER
          and versions[KEY] == recovered[KEY] == SLOT+1 and KEY not in pending,
          "relocation needs the exact acknowledged record")
    check(any(i == KEY and v == SLOT+1 and offsets for i,v,offsets in
              json.loads(IMAGE.read_text())["exceptions"]), "missing original retired version")
    owner, g, head, retired, released, written, dest, commands = row["marker"]
    check(all(type(x) is int for x in row["marker"]) and owner == OWNER and g >= pages and
          1 <= retired <= 12 and 1 <= written <= 12 and 0 <= released <= 2 and
          1 <= commands <= 2, "invalid cleanup plan")
    info = row["media"]
    check(len(info["snapshot"]) == 64 and len(bytes.fromhex(info["snapshot"])) == 32,
          "invalid snapshot digest")

    def read(desc, generation):
        start, used, gap, digest = desc
        check(0 <= start < SPAN and 0 < used <= SPAN and 0 <= gap <= 2,
              "bad committed window")
        packed = HEADER.pack(b"TWRLAB01",generation,start,used,32768,131072,4,OWNER,
                             gap,{2:54,512:55}[pages],pages)
        check(sha256(seal(packed.ljust(PAGE-4,b"\0"))).hexdigest() == digest,
              "metadata checksum mismatch")
        return start,used,gap

    old, used, gap = read(info["prior"],g)
    check((old+retired+released)%SPAN == head and (not released or gap == released and head == 0),
          "unexpected new head")
    copies = info["copies"]
    check(copies == sorted(set(copies)) and all(type(pos) is int and
          2*PAGE <= pos <= SLICE-SIZE for pos in copies), "invalid physical offsets")
    source = locations(info,old,retired,gap)
    check(len(source) == 1 and locations(info,old,used,gap) == source,
          "expected exactly one live copy in the retiring prefix")
    # This fixture selects an interior slice in the first cleaning pass.
    # Reject a changed workload that would need an additional wrap model.
    tail = (old+used)%SPAN
    check(not released and tail+written <= SPAN and old+retired <= SPAN-gap
          and inside(dest,SIZE,tail,written) and not inside(dest,SIZE,old,used),
          "destination outside the new append or already live")
    check(copies == sorted([*source,dest]) or point == 1 and copies == source,
          "unexpected copies of the selected record")
    if info["committed"] is None:
        check(point <= 3, "missing completed relocation descriptor")
        return "source"
    start, new_used, new_gap = read(info["committed"],g+1)
    check(point >= 3 and start == head and new_used-new_gap == used-gap-retired+written
          and new_gap == gap and locations(info,head,new_used,new_gap) == [dest], "invalid published relocation")
    return "destination"
