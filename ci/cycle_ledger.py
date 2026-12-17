# SPDX-License-Identifier: BUSL-1.1
"""Reconstruct lane-local changes from scheduled arrivals and storage refusals."""
from functools import lru_cache
import hashlib
from pathlib import Path
import sys

from durable_report import check
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from reactor_group import shard

MASK = (1 << 64) - 1
SIZES = ((8, 1024), (64, 4096), (256, 8192))


def key_id(slot, count):
    z = (slot + 0x9e3779b97f4a7c15) & MASK
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9 & MASK
    z = (z ^ (z >> 27)) * 0x94d049bb133111eb & MASK
    return slot % 20 + 20 * ((z ^ (z >> 31)) % (count // 20))


def width(i):
    return 2 if i < 16 else (i-16) % 3


def key(i):
    return i.to_bytes(8, "little") + bytes(range(SIZES[width(i)][0]-8))


def value(i, version):
    return (i.to_bytes(8, "little") + version.to_bytes(8, "little") +
            b"x" * (SIZES[width(i)][1] - 16))


def expires(version):
    return version > 0 and ((version-1) // 20) % 16 == 0


@lru_cache(maxsize=4)
def layout(count):
    return [shard(key(i), 4) for i in range(count)]


def requests(count, operations):
    for slot in range(operations):
        yield key_id(slot, count), (slot % 20 + slot // 20) % 20 in (0, 7, 14)


@lru_cache(maxsize=4)
def stream(count, operations):
    return list(requests(count, operations))


def replay(row):
    p = row["plan"]
    count = p["keys"]
    slots = dict(row["REFUSED_SLOTS"])
    check(len(slots) == row["CAPACITY"]["refused"], "refusal ledger")
    owners = layout(count)
    events = [dict(initial=0, pages=0, writes=0, errors=0, reads=0, expired=0, ttl=0)
              for _ in range(4)]
    versions = [0] * count
    updated = ttl_reads = 0
    sizes = [0, 0, 0]
    for i, owner in enumerate(owners):
        events[owner]["initial"] += 1
        events[owner]["pages"] += width(i)+1
    errors = [0] * p["seconds"]
    # Traces need indexed access. A long verification pass must not build
    # or cache one Python tuple per request.
    schedule = requests if p.get("stream_slots") else stream
    for slot, (i, write) in enumerate(schedule(count, p["rate"] * p["seconds"])):
        e = events[owners[i]]
        if write:
            if f"s{slot}" in slots:
                check(slots.pop(f"s{slot}") == 1, "refusal tag")
                e["errors"] += 1
                errors[slot // p["rate"]] += 1
                continue
            e["writes"] += 1
            versions[i] = slot + 1
            e["ttl"] += bool(p["churn_ms"]) and expires(slot+1)
        else:
            e["reads"] += 1
            sizes[width(i)] += 1
            updated += versions[i] > 0
            ttl_reads += bool(p["churn_ms"]) and expires(versions[i])
    check(not slots and errors == [w["refused"] for w in row["windows"]], "refused GET or wrong second")
    for i, v in enumerate(versions):
        if p["churn_ms"] and expires(v):
            events[owners[i]]["expired"] += 1
    c = row["CHURN"]
    check(updated == c["updated_reads"] and ttl_reads == c["ttl_reads"] and
          c["ttl_writes"] == sum(e["ttl"] for e in events), "version or expiry counts")
    check(sizes == [row[f"GET_{v}"]["samples"] for _, v in SIZES], "width counts")
    digest = hashlib.sha256(b"".join(v.to_bytes(8, "little") for v in versions)).hexdigest()
    return events, versions, digest
