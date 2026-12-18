# SPDX-License-Identifier: BUSL-1.1
"""Require matched images, effective grouping, unchanged durability and complete recovery."""
from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from reclaim_reads_report import compare, idle, validate, verify

data = root/"docs/results/reclaim-reads"
idle(data/"idle.jsonl")
pilot = compare(data/"pilot", "BA")
assert all(row["keys"] == 16000 and row["seconds"] == 3 and row["sets"] == 1350
           and row["gets"] == 7650 and row["expired"] == 87 for row in pilot)
assert pilot[0]["final_backlog"] == 374 and pilot[0]["drain_ms"] == 205.262502
assert 2807 < pilot[0]["effective_rate"] < 2809
assert 4.81 < pilot[0]["controller_write_ratio"] < 4.82


def reject(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("accepted corrupt read comparison")


arm = data/"pilot/1-B"
base = json.loads((arm/"verified.json").read_text())
stream = verify(arm/"stream.txt", deadlines=True)
for path in (("combined",), ("before", "storage_refusals"), ("before", "checkpoints"),
             ("cleaner", 1, "reads_saved"), ("cleaner", 2, "commits"), ("final", "bytes_written", 0),
             ("initial", "num_read_ops", 3), ("final", "num_read_ops", 0), ("load", "reused"),
             ("load", "msetnx_by_owner", 0), ("recovered", "expired"), ("recovered", "digest")):
    row = deepcopy(base)
    node = row
    for part in path[:-1]:
        node = node[part]
    node[path[-1]] = 10**12
    reject(lambda: validate(row, stream, True))

with tempfile.TemporaryDirectory() as tmp:
    folder = Path(tmp)
    for name in ("1-B", "2-A"):
        (folder/name).mkdir()
        for file in ("verified.json", "stream.txt"):
            (folder/name/file).write_bytes((data/"pilot"/name/file).read_bytes())
    altered = folder/"2-A/verified.json"
    variant = json.loads(altered.read_text())
    variant["hashes"][0] = "0"*64
    altered.write_text(json.dumps(variant))
    reject(lambda: compare(folder, "BA"))
