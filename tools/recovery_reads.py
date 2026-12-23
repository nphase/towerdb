# SPDX-License-Identifier: BUSL-1.1
"""Bound recovery reads and reject unexpected expiry on otherwise valid records.

Use only after timed writes have expired and all writers have stopped.
"""
from itertools import islice
import time

EXPIRY_WAIT_MS = 5000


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


def read_batch(pipe, keys, *, grouped=False, context="recovery"):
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
    replies = pipe.execute()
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


def scan(client, keys):
    it = iter(keys)
    offset = 0
    with client.pipeline(transaction=False) as pipe:
        while batch := list(islice(it, 16)):
            yield from read_batch(pipe, batch, context=f"recovery starting at index {offset}")
            offset += len(batch)
