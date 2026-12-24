# SPDX-License-Identifier: BUSL-1.1
"""Exercise the archived run above the in-memory trace limit."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import versioned_soak_report as soak

with redirect_stdout(StringIO()) as out:
    soak.report()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/versioned-stream.md").read_text()
assert len(tables)==5 and all(table in doc for table in tables)
row = json.loads((soak.ARCHIVE/"result").read_text())
assert row["stream"]["commands"] > 4194304
for key,value in (("checked",8191),("recovery_bytes",[0,0,4096,0]),("client_sha256","0"*64)):
    damaged = deepcopy(row)
    damaged[key] = value
    try:
        soak.validate(damaged,soak.ARCHIVE/"client")
    except ValueError:
        continue
    raise AssertionError("accepted inconsistent restart or client log")

with redirect_stdout(StringIO()) as out:
    soak.cross()
assert out.getvalue().strip() in doc
folder = soak.ARCHIVE.parent/"cross-0"
row = json.loads((folder/"result").read_text())
for key,value in (("cold_seastar",0),("reopened",row["reopened"]+1),("recovery_bytes",4096)):
    damaged = deepcopy(row)
    damaged[key] = value
    try:
        soak.verify_cross(damaged,folder/"client",0)
    except ValueError:
        continue
    raise AssertionError("accepted inconsistent cross-runtime recovery")
