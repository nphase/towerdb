# SPDX-License-Identifier: BUSL-1.1
"""Replay both native TLS series and reject changes to the measurements."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from cycle_report import validate
from reply_pass import FIELDS, report, snapshot, validate_series


def reject(fn, data):
    try:
        fn(data)
    except ValueError:
        return
    raise AssertionError("invalid reply trial accepted")


plain = dict(reply_slots=0, reuse_replies=0)
reject(snapshot, dict(plain, trace_reply_pass=1))
reject(snapshot, dict(plain, reactor_0_reply_checks=1))
article = (root/"docs/reply-pass.md").read_text()
for suite in ("pass", "mild"):
    rows = list(map(json.loads, (root/f"docs/results/docker-reply-{suite}.jsonl").read_text().splitlines()))
    with redirect_stdout(StringIO()) as out:
        report(rows)
    assert out.getvalue().strip() in article
    reject(validate_series, rows[:-1])
    reject(validate_series, rows[::-1])
    reject(validate_series, [dict(rows[0], digest="changed")]+rows[1:])
    reject(validate, dict(rows[1], reopened_trace=1))
    reject(validate, dict(rows[4], reopened_early_replies=1))
    reject(validate, dict(rows[0], reply_pass=rows[1]["reply_pass"]))
    reject(validate, dict(rows[3], info=dict(rows[3]["info"], native_mtls=0)))
    reject(validate, dict(rows[4], info=dict(rows[4]["info"], early_replies=0)))
    for key, value in (("mode", True), ("slots", 1), ("reuse", 1), ("owners", [])):
        reject(validate, dict(rows[1], reply_pass=dict(rows[1]["reply_pass"], **{key: value})))
    for field in FIELDS:
        bad = deepcopy(rows[2])
        del bad["reply_pass"]["owners"][0][field]
        reject(validate, bad)
    for i, key, value in ((1, "visits", 1), (2, "checks", 0), (2, "visits", 10**12),
                          (2, "remote", -1), (2, "slow", 10**12), (2, "depth", 257),
                          (2, "max_ns", 10**14), (3, "sends", 1), (3, "send_ns", 1),
                          (3, "deferred", 1), (4, "failed", 1), (4, "partial", 10**10),
                          (4, "send_ns", 10**14), (4, "ready_ns", 0), (4, "sends", 0)):
        bad = deepcopy(rows[i])
        bad["reply_pass"]["owners"][0][key] = value
        reject(validate, bad)
    bad = deepcopy(rows[4])
    bad["info"]["owners"][0]["early_local"] += 1
    reject(validate, bad)
