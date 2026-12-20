# SPDX-License-Identifier: BUSL-1.1
"""Compare the archived, failed reattachment image with acknowledged final versions."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
import mmap
from pathlib import Path
import struct

from durable_report import check
from pcie_staging import DESCRIPTOR, HEADER, NS, PAGE, RATE, SLICE, SOURCE, crc32c, is_set
from cycle_ledger import expires, key, layout, replay, value

IMAGE = SOURCE.with_name("gce-pcie-image.json")
WORD = struct.Struct("<Q")
CHECKSUM = struct.Struct("<I")


def expected(row):
    events,versions,digest = replay(row)
    check(events == row["model"] and digest == row["digest"] and len(versions) == 58000 and
          row["failure"]["error"] == "reactor fenced: invalid record" and "checked" not in row and
          row["info"]["durability"] == "durable" and row["plan"]["churn_ms"] == 100 and
          row["plan"]["rate"] == RATE and row["plan"]["seconds"] == 60 and
          row["LOAD"]["completed"] == 960000 and row["SET"]["samples"] == 144000 and
          row["status"] == row["CAPACITY"]["refused"] == 0, "wrong failed SSD workload")
    return versions


def check_client(raw, versions):
    lines = [line.split()[1:] for line in raw.splitlines() if line.startswith(b"VERSIONS ")]
    check(lines == [[f"k{i}={v}".encode() for i,v in enumerate(versions)]], "archived client version mismatch")


def encoded(i, version):
    k,v = key(i),value(i,version)
    return HEADER.pack(b"TDR1",len(k),len(v),0)+k+v


def inside(offset, size, head, used):
    # These descriptors have no wrap gap. A record must fit without
    # crossing the physical slice boundary, even if the ring wraps.
    return (2*PAGE <= offset and offset+size <= SLICE and
            (offset-(2+head)*PAGE) % (SLICE-2*PAGE)+size <= used*PAGE)


def descriptor(owner, state, head, used):
    check(0 <= head < 32766 and 0 < used <= 32766, "bad log geometry")
    raw = DESCRIPTOR.pack(b"TOWERRS2",max(state["generations"]),head,used,32768,131072,4,owner,0)
    prefix = raw.ljust(PAGE-4,b"\0")
    block = prefix+CHECKSUM.pack(crc32c(prefix))
    check(sha256(block).hexdigest() == state["descriptor_sha256"], "unexpected active descriptor")
    return block


def locations(data, versions):
    """Exhaustive search, including stale pages and records packed at nonzero offsets."""
    found = defaultdict(list)
    pos = -1
    while (pos := data.find(b"TDR1",pos+1)) >= 0:
        body = pos+HEADER.size
        if body+WORD.size > len(data):
            continue
        i = WORD.unpack_from(data,body)[0]
        if i >= len(versions) or expires(versions[i]):
            continue
        record = encoded(i,versions[i])
        end = pos+len(record)
        if (end+4 <= len(data) and data[pos:end] == record and
                CHECKSUM.unpack_from(data,end)[0] == crc32c(record)):
            found[i].append(pos)
    return found


def inspect(data, row, versions):
    failure = row["failure"]
    check(len(data) == 4*SLICE and sha256(data).hexdigest() == failure["region_sha256"],
          "expected the archived failed 512 MiB image")
    heads = []
    for owner,state in enumerate(failure["owners"]):
        base = owner*SLICE
        copies = [data[base+j*PAGE:base+(j+1)*PAGE] for j in (0,1)]
        fields = [DESCRIPTOR.unpack_from(block) for block in copies]
        check([d[1] for d in fields] == state["generations"], "descriptor generation mismatch")
        head,used = max(fields,key=lambda d:d[1])[2:4]
        block = descriptor(owner,state,head,used)
        check(block in copies, "missing original descriptor")
        duplicates = [page for page in range(2,32768)
                      if data[base+page*PAGE:base+(page+1)*PAGE] == block]
        check(duplicates == state["duplicates"], "different misplaced descriptors")
        heads.append([head,used])

    owners = layout(len(versions))
    found = locations(data,versions)
    exceptions = []
    for i,version in enumerate(versions):
        if expires(version):
            continue
        o = owners[i]
        positions = found.get(i,[])
        length = len(encoded(i,version))+4
        if any(inside(pos-o*SLICE,length,*heads[o]) for pos in positions):
            continue
        # A separate, header-independent search. These prefixes encode
        # the 64-bit key ID and the final version in little endian.
        prefix = value(i,version)[:16]
        check(positions or data.find(prefix) == -1, "record missing but value prefix survived")
        exceptions.append([i,version,positions])
    return dict(region_sha256=failure["region_sha256"],digest=row["digest"],heads=heads,
                in_image=len(found),exceptions=exceptions)


def collect(path, client, row):
    versions = expected(row)
    check_client(client.read_bytes(),versions)
    with path.open("rb") as f, mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ) as data:
        return inspect(data,row,versions)


def verify(row, data):
    """Check the compact projection. Only the raw scan can establish absence."""
    return verify_inventory(row,data,expected(row))


def verify_inventory(row, data, versions):
    homes = layout(len(versions))
    failure = row["failure"]
    heads = data["heads"]
    check(data["region_sha256"] == failure["region_sha256"] and data["digest"] == row["digest"]
          and len(heads) == len(failure["owners"]) == 4, "capture or ledger mismatch")
    stats = []
    for owner,(head,used) in enumerate(heads):
        state = failure["owners"][owner]
        descriptor(owner,state,head,used)
        dups = state["duplicates"]
        check(sorted(set(dups)) == dups and all(inside(p*PAGE,PAGE,head,used) for p in dups),
              "descriptor outside the selected log")
        stats.append(dict(expected=0,duplicates=len(dups),outside=0,missing=0,distances=[]))
    for home,v in zip(homes,versions,strict=True):
        stats[home]["expected"] += not expires(v)
    last = -1
    ranges,missing = [],[]
    for i,version,positions in data["exceptions"]:
        check(last < i < len(versions) and version == versions[i] and not expires(version)
              and positions == sorted(set(positions)), "wrong exception or expired value")
        last = i
        o = homes[i]
        if not positions:
            stats[o]["missing"] += 1
            missing.append((version-1,i,o,len(value(i,version))))
            continue
        stats[o]["outside"] += 1
        size = len(encoded(i,version))+4
        head,used = heads[o]
        for pos in positions:
            offset = pos-o*SLICE
            check(2*PAGE <= offset and offset+size <= SLICE and
                  not inside(offset,size,head,used), "misclassified record")
            relative = (offset-(head+2)*PAGE) % (SLICE-2*PAGE)
            check(relative >= used*PAGE and relative+size <= SLICE-2*PAGE, "overlap with selected log")
            stats[o]["distances"].append((head+2-offset//PAGE)%32766)
            ranges.append((pos,pos+size))
    ranges.sort()
    check(all(a[1] <= b[0] for a,b in zip(ranges,ranges[1:])), "overlapping copies")
    check(data["in_image"] == sum(s["expected"]-s["missing"] for s in stats)
          and all(s["expected"] >= s["missing"]+s["outside"] for s in stats), "image total")
    return stats,sorted(missing)


def timeline(row, missing):
    from pcie_tail import bound
    floor,_,_,windows = bound(row)
    # Client seconds are one-based. Every due time is on the 62.5 us grid.
    latest = max(w["second"]*10**9-NS+w["max_ns"] for w in windows)
    check(missing and missing == sorted(missing) and all(0 <= t < RATE*60 and is_set(t) for t,*_ in missing),
          "need missing scheduled writes in order")
    start,end = missing[0][0],missing[-1][0]
    return dict(first_ns=start*NS,last_ns=end*NS,span_ns=(end-start)*NS,
                sets=sum(is_set(t) for t in range(start,end+1)),floor_ns=floor,
                latest_ns=latest,separation_ns=start*NS-latest)


def table(stats):
    yield "| Owner | Expected | Inside log | Outside only | Absent | Pages before head | Misplaced descriptors |"
    yield "|---:|---:|---:|---:|---:|---:|---:|"
    for i,s in enumerate(stats):
        gaps = s["distances"]
        span = f"{min(gaps)}–{max(gaps)}" if gaps else "—"
        n = s["expected"]-s["outside"]-s["missing"]
        yield (f"| {i} | {s['expected']:,} | {n:,} | {s['outside']} | {s['missing']} | "
               f"{span} | {s['duplicates']} |")


def writes(missing):
    yield "| SET slot | Due time s | Key ID | Owner | Value bytes |"
    yield "|---:|---:|---:|---:|---:|"
    for slot,i,o,size in missing:
        yield f"| {slot:,} | {slot*NS/1e9:.7f} | {i:,} | {o} | {size:,} |"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--capture", type=Path, help="first.raw in the original archive beside client")
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    row = json.loads(SOURCE.read_text())
    data = (collect(args.capture,args.capture.with_name("client"),row) if args.capture
            else json.loads(args.results.read_text()))
    stats,missing = verify(row,data)
    if args.capture:
        print(json.dumps(data,separators=(",",":")))
    else:
        print("\n".join(table(stats)))
        print()
        print("\n".join(writes(missing)))
        print(timeline(row,missing))
