# SPDX-License-Identifier: BUSL-1.1
"""Independent byte checks for the small, single-namespace live interruption fixture."""
from hashlib import sha256
import struct

from durable_report import check
from storage_format import DESCRIPTOR, HEADER, PAGE, crc32c

WORD = struct.Struct("<Q")
CRC = struct.Struct("<I")


def sealed(body):
    return body + CRC.pack(crc32c(body))


def active(data):
    candidates = []
    for i in range(2):
        raw = data[i*PAGE:(i+1)*PAGE]
        if len(raw) != PAGE or sealed(raw[:-4]) != raw:
            continue
        tag, generation, head, used, blocks, whole, count, owner, gap = DESCRIPTOR.unpack_from(raw)
        check((tag == b"TOWERR02" and (whole, count, owner) == (0, 0, 0)) or
              (tag == b"TOWERRS2" and (whole, count, owner) == (blocks, 1, 0)), "wrong layout")
        span = blocks-2
        check(generation > 0 and generation % 2 == i and blocks*PAGE == len(data)
              and gap <= 2 and head < span-gap and gap < used <= span-5+gap
              and (not gap or head+used > span), "bad interruption descriptor")
        candidates.append((generation, head, used, gap, raw))
    check(candidates, "no readable commit")
    return max(candidates)


def records(data, offline):
    """Walk only the published arc, excluding the wrap gap and unpublished tail."""
    generation, head, used, gap, _ = active(data)
    check((generation, used) == (offline["generation"], offline["pages"]), "wrong generation")
    span = len(data)//PAGE - 2
    high = min(used, span-gap-head)
    low = used - high - gap
    live = {}
    for block, pages in ((2+head, high), (2, low)):
        while pages:
            start = pos = block*PAGE
            while pos < start+PAGE and data[pos]:
                tag, k, size, ttl = HEADER.unpack_from(data, pos)
                deleted = size == 65535
                check(tag == b"TDR1" and k == 8 and (size == 8192 or (deleted and not ttl)),
                      "unexpected live record")
                key, = WORD.unpack_from(data, pos + HEADER.size)
                body = pos + HEADER.size + k
                end = body + (0 if deleted else size)
                check(end+4 <= start+min(pages, 3)*PAGE and
                      sealed(data[pos:end]) == data[pos:end+4], "damaged live record")
                if deleted:
                    live.pop(key, None)
                else:
                    live[key] = (data[body:end], ttl)
                pos = end + 4
            n = (pos-start+PAGE-1)//PAGE
            check(n and not any(data[pos:start+n*PAGE]), "invalid extent padding")
            pages -= n
            block += n
    check(len(live) == offline["indexed"], "offline record total")
    return live


def check_values(live, state, receipt, now_ms):
    """Compare the published bytes before either server can sweep expiries."""
    from live_schedule import Versions
    from powercheck import value
    plan, cut = receipt["live"], receipt["interrupted"]
    schedule = Versions(state.count, plan["commands"])
    timed = set()
    for offset in range(state.count):
        key = state.first + offset
        confirmed, _, _ = schedule.history(offset, cut["prefix"], interrupted=True)
        versions = [confirmed]
        if offset in cut["pending"]:
            versions.append(cut["pending"][offset])
        actual = live.get(key)
        for v in versions:
            expires = bool(v and plan["ttl_ms"] and (v-1)//20 % 16 == 0)
            if actual is None and expires:
                break
            if actual is not None and expires == bool(actual[1]) and actual[1] <= now_ms and \
                    actual[0] == value(state.seed, key, v+1):
                if expires:
                    timed.add(key)
                break
        else:
            raise ValueError(f"unexpected published bytes at ID {key}")
    check(all(state.first <= key < state.first+state.count for key in live), "unexpected ID")
    return timed


def check_expiry(source, reopened, timed):
    """Rebuild the only permitted changes with an expiry budget of one."""
    generation, head, used, _, descriptor = active(source)
    expected = bytearray(source)
    span = len(source)//PAGE - 2
    remaining = set(timed)
    retired = []
    for i in range(len(timed)):
        block = (2 + (head+used+i) % span)*PAGE
        key, = WORD.unpack_from(reopened, block+HEADER.size)
        check(key in remaining, "expiry removed an unexpected key")
        remaining.remove(key)
        retired.append(key)
        body = HEADER.pack(b"TDR1", 8, 65535, 0) + WORD.pack(key)
        expected[block:block+PAGE] = sealed(body).ljust(PAGE, b"\0")
        next_generation = generation+i+1
        update = bytearray(descriptor[:-4])
        WORD.pack_into(update, 8, next_generation)
        WORD.pack_into(update, 24, used+i+1)
        start = (next_generation % 2)*PAGE
        expected[start:start+PAGE] = sealed(bytes(update))
    check(expected == reopened, "unexpected mutation outside the expiry publications")
    return dict(tombstones=retired, image_sha256=sha256(expected).hexdigest())
