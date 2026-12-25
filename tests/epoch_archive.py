# SPDX-License-Identifier: BUSL-1.1
"""Check both interrupted histories, the recorded controller traffic and the published tables."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from sparse_epoch_report import report, validate

with redirect_stdout(StringIO()) as tables:
    runs = report(sys.argv[1])
parts = tables.getvalue().strip().split("\n\n")
doc = (root/"docs/sparse-epochs.md").read_text()
assert list(runs)==["pilot","full"] and len(parts)==3 and all(p in doc for p in parts)
for name,(row,shape,history,summary) in runs.items():
    for path in (("verification","pending_attempted"),("verification","acknowledged_sets"),
                 ("verification","checked"),("recovered",0,"keys"),("read","bytes_written",2),
                 ("completed",0,0,"ring_retired_pages"),("plan","rate"),("cut_second",)):
        bad = deepcopy(row)
        dst = bad
        for key in path[:-1]:
            dst = dst[key]
        dst[path[-1]] ^= 1<<30
        try:
            validate(name,bad,shape,history,summary)
        except ValueError:
            continue
        raise AssertionError(f"accepted inconsistent {path}")
    assert summary["inherited_gets"]==sum(r["inherited_gets"] for r in history)
    assert summary["replies"]==sum(r["replies"] for r in history)
