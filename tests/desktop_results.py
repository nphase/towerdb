# SPDX-License-Identifier: BUSL-1.1
"""Reject changed runtime, host, timing, recovery and controller evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from desktop_report import report
from desktop_path import check_recovery


def reject(rows, duration):
    try:
        with redirect_stdout(StringIO()):
            report(rows, duration)
    except ValueError:
        return
    raise AssertionError("altered runtime evidence accepted")


def results(tag, duration):
    log = repo/f"docs/results/docker-desktop{tag}.jsonl"
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    with redirect_stdout(StringIO()) as table:
        report(rows, duration)
    assert table.getvalue().strip() in (repo/"docs/desktop-path.md").read_text()
    for path, key, wrong in [
        ([], "client_system", "Windows"),
        ([], "restored_with", rows[0]["engine"]),
        (["proxy"], "stot", 21),
        (["cpus"], "server", 1),
        (["end"], "durability", "buffered"),
        (["end"], "checkpoints", 0),
        (["end"], "storage_refusals", 1),
        (["offline"], "generation", 1),
        (["activity"], "ring_start_pct", 75),
        (["activity"], "keys", 9999),
        (["activity"], "expiry_budget", 8),
        (["activity"], "reactor_expired", 9999),
        (["activity"], "async_commits", 1),
        (["activity"], "pages_written", 123456),
        ([], "recovery_bytes", 5),
        (["recovery"], "checked", 4099),
        (["recovery"], "digest", "0"*64),
        (["windows", 0], "late", 5500),
    ]:
        broken = deepcopy(rows)
        obj = broken[0]
        for part in path:
            obj = obj[part]
        obj[key] = wrong
        reject(broken, duration)
    return rows


# Make both legitimate forms of recovery work deterministic even when
# every TTL has been swept before SIGKILL in the measured runs.
base = dict(async_commits=0, ring_start_pct=93, expiry_budget=1, keys=6,
            reactor_expired=1, pages_written=2, checkpoints=0, ring_relocated_pages=0)
prior = dict(generation=17, indexed=7)
check_recovery(base, prior, 18, 8192)
check_recovery(dict(base, checkpoints=1, ring_relocated_pages=1), prior, 18, 8192)
check_recovery(dict(base, checkpoints=1, ring_relocated_pages=1, pages_written=4), prior, 19, 16384)
for invalid, epoch, traffic in [
    (base, 18, 4096),
    (dict(base, pages_written=0), 17, 0),
    (dict(base, pages_written=4), 19, 16384),
    (dict(base, keys=7), 18, 8192),
]:
    try:
        check_recovery(invalid, prior, epoch, traffic)
    except ValueError:
        continue
    raise AssertionError("incorrect recovery accounting accepted")

pilot = results("-pilot", 12)
main = results("", 60)
reject(main[::-1], 60)
reject(main[:-1], 60)
for field in ("client_binary", "server_binary", "client_log"):
    broken = deepcopy(main)
    broken[0][field] = broken[1]["client_log"]
    reject(broken, 60)
