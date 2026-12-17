# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the expiry tables and reject damaged or mixed-schedule data."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from expiry_report import COUNTERS, delay_report, paired_report, report, reuse_report, validate


def reject(fn, data):
    try:
        fn(data)
    except ValueError:
        return
    raise AssertionError("invalid expiry result accepted")


path = repo / "docs/results/docker-expiry.jsonl"
rows = list(map(json.loads, path.read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/expiry.md").read_text()
reject(report, rows[:-1])
reject(report, rows[::-1])
for row in rows:
    for key in ("owners", "budget", "limit", "recovered", "absent", "start_ns"):
        bad = deepcopy(row)
        bad[key] += 10**12
        reject(validate, bad)
    for section, key in (("GET", "samples"), ("SET", "samples"), ("plan", "rate"),
                         ("LOAD", "completed"), ("CAPACITY", "refused"),
                         ("final", "storage_refusals"), ("final", "logical_bytes")):
        bad = deepcopy(row)
        bad[section][key] += 1
        reject(validate, bad)
    for key in ("latest_ns", "first_ns", "target_ns", "interleaves", "checkpoints"):
        bad = deepcopy(row)
        bad["turns"][1][key] += 10**12
        reject(validate, bad)
    for key in ("counts", "released_ns", "miss_ns", "history"):
        bad = deepcopy(row)
        bad["turns"][2][key].pop()
        reject(validate, bad)
    bad = deepcopy(row)
    bad["turns"][0]["history"][-1][1][0] = 1
    reject(validate, bad)
    bad = deepcopy(row)
    bad["windows"][-1]["backlog"] += 1
    reject(validate, bad)


path = repo / "docs/results/docker-expiry100.jsonl"
scheduled = list(map(json.loads, path.read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    reuse_report(scheduled)
assert table.getvalue().strip() in (repo / "docs/expiry.md").read_text()
reject(reuse_report, scheduled[1:])
reject(reuse_report, scheduled[::-1])
reject(report, scheduled)
reject(reuse_report, rows)
for row, original in zip(scheduled, rows):
    bad = deepcopy(row)
    bad["case"] = original["case"]
    reject(validate, bad)
    bad = deepcopy(original)
    bad["case"] = row["case"]
    reject(validate, bad)
    for k in ("refused", "owner_refusals"):
        bad = deepcopy(row)
        bad["turns"][2][k][0] += 1
        reject(validate, bad)
    bad = deepcopy(row)
    bad["final"]["storage_refusals"] += 1
    reject(validate, bad)
    bad = deepcopy(row)
    bad["CAPACITY"]["refused"] += 1
    reject(validate, bad)
    bad = deepcopy(row)
    bad["turns"][1]["attempts"].pop()
    reject(validate, bad)
    for i, j, value in ((0, 0, 99999999), (1, 0, 100000000), (2, 1, 10**12),
                        (0, 2, -1), (-1, 2, 9)):
        bad = deepcopy(row)
        bad["turns"][1]["attempts"][i][j] = value
        reject(validate, bad)


path = repo / "docs/results/docker-expiry-pairs.jsonl"
pairs = list(map(json.loads, path.read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    paired_report(pairs)
assert table.getvalue().strip() in (repo / "docs/async-expiry.md").read_text()
reject(paired_report, pairs[:-1])
reject(paired_report, pairs[::-1])
reject(paired_report, scheduled)
for row in pairs:
    bad = deepcopy(row)
    bad["async_expiry"] ^= 1
    reject(validate, bad)
    if not row["async_expiry"]:
        bad = deepcopy(row)
        bad["final"]["expiry_reads"] = [0] * row["owners"]
        reject(validate, bad)
        continue
    for counter in COUNTERS:
        bad = deepcopy(row)
        bad["turns"][1][counter][0] += 1
        reject(validate, bad)
        bad = deepcopy(row)
        bad["final"][counter].pop()
        reject(validate, bad)
    for counter, invalid in (("expiry_reads", 0), ("expiry_commits", 0),
                             ("gets_during_expiry_commit", 200000)):
        bad = deepcopy(row)
        for t in bad["turns"]:
            t[counter] = [invalid] * row["owners"]
        bad["final"][counter] = [invalid * 3] * row["owners"]
        reject(validate, bad)


delayed = list(map(json.loads, (repo / "docs/results/docker-expiry-delay.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    delay_report(delayed)
assert table.getvalue().strip() in (repo / "docs/async-expiry.md").read_text()
reject(delay_report, delayed[::-1])
for field in ("async_expiry", "reads", "commits", "concurrent", "expired", "checked", "pages_read",
              "latest_ns", "sent_ns", "miss_ns", "hit_ns"):
    bad = deepcopy(delayed)
    bad[1][field] = -1
    with redirect_stdout(StringIO()):
        reject(delay_report, bad)
