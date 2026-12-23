# SPDX-License-Identifier: BUSL-1.1
"""Bound recovery reads and reject unexpected expiry on otherwise valid records.

Use only after timed writes have expired and all writers have stopped.
"""
from itertools import islice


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
