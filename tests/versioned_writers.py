# SPDX-License-Identifier: BUSL-1.1
"""Validate the selected paired traces and reproduce the stage totals."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import versioned_writers as w

with redirect_stdout(StringIO()) as out:
    w.report()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/versioned-writers.md").read_text()
assert len(tables)==3 and all(t in doc for t in tables)
ops,owners = w.schedule()
with (w.ARCHIVE/"5.jsonl").open() as f:
    next(f)
    item = json.loads(next(f))
for part,index in (("following",2),("server",0),("times",0),("queue",2)):
    changed = deepcopy(item)
    changed[part][index] += 10**11
    try:
        w.details(changed,ops,owners)
    except ValueError:
        continue
    raise AssertionError(f"accepted inconsistent {part}")
