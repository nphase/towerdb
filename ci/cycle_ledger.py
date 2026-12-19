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


@lru_cache(maxsize=4)
def planned_sets(count, operations):
    """Totals by record width, including serial preload, before refusals."""
    sets = [0] * len(SIZES)
    for i in range(count):
        sets[width(i)] += 1
    for i, write in stream(count, operations):
        if write:
            sets[width(i)] += 1
    return tuple(sets)


def socket_counts(row):
    """Check streaming lanes and their wait counters against the arrival sequence."""
    p, values = row["plan"], row["STREAM"]
    clients = p["clients"]
    expected = {"peak_per_lane": values["peak_per_lane"]}
    if clients != 20:
        for i in range(clients):
            expected[f"gets{i}"] = expected[f"sets{i}"] = 0
        for key, write in requests(p["keys"], p["rate"] * p["seconds"]):
            expected[("sets" if write else "gets") + str(key % clients)] += 1
    check(values == expected, "different request distribution across sockets")
    wait, total = row["DISPATCH"], row["GET_SUM"]
    check(min(wait.values()) >= 0 and wait["after_get"] + wait["after_set"] <= row["GET"]["samples"]
          and all(sum(w[key] for w in row["windows"]) == wait[key] for key in ("blocked_ns", "other_ns"))
          and wait["blocked_ns"] + wait["other_ns"] == total["dispatch_ns"]
          and row["GET_LATE"]["blocked_ns"] <= wait["blocked_ns"]
          and total["dispatch_ns"] + total["rtt_ns"] == total["elapsed_ns"], "client timing totals")


def write_volume(row):
    """For a validated mixed trial, separate client payload from engine writes."""
    n = row["plan"]["keys"]
    counts = list(planned_sets(n, row["CAPACITY"]["offered"]))
    for label in row["REFUSED_SLOTS"]:
        counts[width(key_id(int(label[1:]), n))] -= 1
    commands = sum(counts)
    check(min(counts) >= 0 and commands == n + row["SET"]["samples"], "accepted SET count")
    payload = sum(c * (k + v) for c, (k, v) in zip(counts, SIZES))
    data_pages = sum((idx + 1) * c for idx, c in enumerate(counts))
    m = row["info"]
    # SET records add a 20-byte header. Expiration can append a tombstone
    # or the cleaner can discard the record without one.
    extra = m["logical_bytes"] - payload - 20 * commands
    expiry = sum(o["expiry_commits"] for o in m["owners"])
    check((20 + SIZES[0][0]) * expiry <= extra <= (20 + SIZES[-1][0]) * row["CHURN"]["ttl_writes"],
          "logical SET or expiry bytes")
    # The per-record page total assumes separate writes. Appending a
    # follower to a group can eliminate at most one rounding boundary.
    # Charge relocation pages separately when the fixture records them.
    joined = sum(o["joined_sets"] for o in m["owners"])
    relocated = sum(o.get("ring_relocated_pages", 0) for o in m["owners"])
    check(0 <= joined <= row["SET"]["samples"] and relocated >= 0 and
          m["pages_written"] >= data_pages - joined + m["commit_generations"] + expiry + relocated,
          "missing data, publication, relocation or expiry pages")
    return payload, data_pages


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
