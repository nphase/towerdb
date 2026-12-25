# SPDX-License-Identifier: BUSL-1.1
"""Bound recovery reads and reject unexpected expiry on otherwise valid records.

Use only after timed writes have expired and all writers have stopped.
"""
from itertools import islice
import re
import time

EXPIRY_WAIT_MS = 5000


def read_only_id(info, expected=None):
    """Tie the scan to one durable, write-protected server start."""
    marker = info.get("recovery_id")
    if (info.get("durability") != "durable" or info.get("read_only") not in (1, "1")
            or info.get("pages_written") not in (0, "0") or not isinstance(marker, str)
            or not re.fullmatch("r[0-9a-f]{32}", marker) or (expected is not None and marker != expected)):
        raise ValueError("expected the same --read-only server with zero pages written")
    return marker


def execute_reads(pipe, recovery_id):
    # redis-py can use a different connection for each pipeline. Check the
    # marker in the same request stream as the values and TTLs it covers.
    if recovery_id is None:
        return pipe.execute()
    pipe.config_get("tower-recovery-id")
    replies = pipe.execute()
    if not replies or replies.pop() not in ({"tower-recovery-id": recovery_id},
                                            {b"tower-recovery-id": recovery_id.encode("ascii")}):
        raise ValueError("recovery pipeline reached a different server start")
    return replies


def check_population(client, persistent, count, expiry_wait_ms):
    """After the full scan allow the expiry sweeper to remove stale index entries."""
    if not (0 <= persistent <= count and expiry_wait_ms >= 0):
        raise ValueError("invalid population check")
    deadline = time.monotonic_ns() + expiry_wait_ms*1_000_000
    while True:
        observed = client.dbsize()
        if observed == persistent:
            return
        remaining = deadline-time.monotonic_ns()
        # Wait only for counts compatible with stale expiry entries.
        # A missing persistent key or a count beyond the original range
        # is a hard failure even if another poll would match.
        if not persistent < observed <= count or remaining <= 0:
            raise ValueError(f"unexpected final key count, expected {persistent}, observed {observed}")
        time.sleep(min(50_000_000, remaining)/1_000_000_000)


def read_batch(pipe, keys, *, grouped=False, context="recovery", recovery_id=None):
    keys = list(keys)
    if not 1 <= len(keys) <= 32:
        raise ValueError("invalid recovery batch size")
    if grouped:
        # Keep owner-local groups in one MGET. Cross-owner scans use
        # independent GETs in the same non-transactional pipeline.
        pipe.mget(keys)
    else:
        for key in keys:
            pipe.get(key)
    for key in keys:
        pipe.pttl(key)
    replies = execute_reads(pipe, recovery_id)
    n = 1 if grouped else len(keys)
    if len(replies) != n + len(keys):
        raise ValueError("incomplete recovery pipeline")
    values = replies[0] if grouped else replies[:n]
    if not isinstance(values, list) or len(values) != len(keys):
        raise ValueError("incomplete recovery values")
    for index, (value, ttl) in enumerate(zip(values, replies[n:])):
        if type(ttl) is not int or ttl != (-2 if value is None else -1):
            raise ValueError(f"unexpected expiry in {context}, batch offset {index}")
    return values


def scan(client, keys, *, recovery_id=None):
    it = iter(keys)
    offset = 0
    with client.pipeline(transaction=False) as pipe:
        while batch := list(islice(it, 16)):
            yield from read_batch(pipe, batch, context=f"recovery starting at index {offset}",
                                  recovery_id=recovery_id)
            offset += len(batch)
