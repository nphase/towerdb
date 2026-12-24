# SPDX-License-Identifier: BUSL-1.1
"""Exercise owner-local trims over RESP and validate the SPDK receipts."""
from contextlib import closing, redirect_stdout
from io import StringIO
import os
from pathlib import Path
import sys
import tempfile
import time

from network import Client, serve
from reactor_group import info, shard

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"ci"))
import trim_report as report
import batch_report
from headroom_report import settled, thresholds


def rejects(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("inconsistent prefix counters accepted")


def archives():
    base = report.ARCHIVE
    with redirect_stdout(StringIO()) as result:
        report.report()
    doc = (ROOT/"docs/trim-prefix.md").read_text()
    for table in result.getvalue().strip().split("\n\n"):
        assert table in doc
    row = report.read(base/"minute"/"2-T"/"verified.json")
    lengths = thresholds(row, "T")
    for target, field in [(row["trim"], "bytes"), (row["trim"]["owners"][0], "pages"),
                          (row["nvme"][0], "read_commands")]:
        target[field] += 1
        rejects(lambda: settled(row, thresholds=lengths))
        target[field] -= 1
    for k in ("commits", "extents"):
        owner = row["trim"]["owners"][0]
        before, owner[k] = owner[k], 0
        rejects(lambda: settled(row, thresholds=lengths))
        owner[k] = before
    data = report.rows(base/"runtime.jsonl")
    data[1]["trimmed"][1] -= 1
    rejects(lambda: list(report.ordered(data)))

    with redirect_stdout(StringIO()) as result:
        batch_report.report()
    doc = (ROOT/"docs/batch-pressure.md").read_text()
    for table in result.getvalue().strip().split("\n\n"):
        assert table in doc
    batch = report.rows(batch_report.ARCHIVE)
    for field in ("refused", "checked", "commits", "written", "extra", "wraps", "pages"):
        batch[0][field] += 1
        rejects(lambda: batch_report.verify(batch))
        batch[0][field] -= 1
    batch[1]["versions"][0] = 9
    rejects(lambda: batch_report.verify(batch))
    rejects(lambda: batch_report.verify(batch[:-1]))


def live(path):
    keys = [next(bytes([i])*256 for i in range(256) if shard(bytes([i])*256) == owner) for owner in range(2)]
    value = b"z"*8192
    params = dict(shards=2, reactor=True, ring=True, pages=64, keys=16)
    with serve(path, **params, word=True, trim_prefix=True) as (port, proc), closing(Client(port)) as c:
        assert info(c)[b"prefix_bytes_per_shard"] == 16
        for generation in range(41):
            for k in keys:
                assert c("SET", k, bytes([generation])+value[1:]) == b"+OK"
        assert c("DEL", keys[0]) == b":1"
        limit = time.monotonic()+5
        while True:
            meta = info(c)
            if meta[b"reactor_0_ring_trim_commits"] == 41 and meta[b"reactor_1_ring_trim_commits"] == 40:
                break
            assert time.monotonic() < limit
            time.sleep(.005)
        assert meta[b"reactor_0_ring_trim_pages"] == 124 and meta[b"reactor_1_ring_trim_pages"] == 120
        assert meta[b"reactor_0_ring_data_pages"] == 0 and meta[b"reactor_1_ring_data_pages"] == 3
        assert meta[b"checkpoints"] == 0
        proc.kill()
        proc.wait()
    with serve(path, **params) as (port, _), closing(Client(port)) as c:
        assert c("GET", keys[0]) is None and c("GET", keys[1]) == bytes([40])+value[1:]
        assert b"trim_prefix" not in info(c) and c("DBSIZE") == b":1"


archives()
if hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
    sys.exit(77)
with tempfile.TemporaryDirectory() as tmp:
    live(tmp+"/trim")
