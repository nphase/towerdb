# SPDX-License-Identifier: BUSL-1.1
"""Cross-check the maximum-record tables and reject inconsistent reports."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from wide_report import VARIANTS, report, validate


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid trial accepted")


for suite in VARIANTS:
    path = repo / f"docs/results/docker-{suite}.jsonl"
    rows = list(map(json.loads, path.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(suite, rows)
    assert table.getvalue().strip() in (repo / "docs/wide.md").read_text()
    reject(report, suite, rows[::-1])
    reject(report, suite, rows[:-1])
    for group, key, wrong in (
        ("plan", "key_bytes", 255), ("info", "async_probes", 0), ("info", "poll_us", 10),
        ("info", "reactor_forwarded", 0), ("info", "logical_bytes", 1),
        ("info", "rejected_commands", 1), ("info", "nvme_shard_pages", 1024),
        ("info", "commit_generations", 0), ("info", "pages_written", 0),
        ("info", "storage_refusals", -1), ("CAPACITY", "refused", -1),
        ("GET", "samples", 0), ("SET", "samples", 0), ("LOAD", "drain_ns", 10**15),
        ("DISPATCH", "blocked_ns", -1), ("GET_SUM", "rtt_ns", 1),
    ):
        bad = deepcopy(rows[1])
        bad[group][key] = wrong
        reject(validate, bad)
    for key in ("markers", "checked", "reopened", "client_cpu_ns"):
        bad = deepcopy(rows[1])
        bad[key] = 0
        reject(validate, bad)
    for key in ("keys", "inflight", "probe_reads", "async_commits", "async_gets", "joined_sets",
                "storage_refusals", "forwarded", "pipe_signals"):
        bad = deepcopy(rows[1])
        bad["info"]["owners"][0][key] = 999999
        reject(validate, bad)
    if suite == "density":
        for key in ("ring_async_commits", "ring_async_extents", "ring_inline_gets", "ring_async_writes"):
            bad = deepcopy(rows[2])
            bad["info"]["owners"][1][key] = 10**8
            reject(validate, bad)
        bad = deepcopy(rows[0])
        assert bad["CAPACITY"]["refused"] > 0
        bad["status"] = 0
        reject(validate, bad)
