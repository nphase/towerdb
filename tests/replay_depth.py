# SPDX-License-Identifier: BUSL-1.1
"""Check the cold recovery matrix, physical reads and CLI constraints."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"ci"))
import replay_depth as d


with tempfile.TemporaryDirectory() as tmp:
    base = Path(tmp)/"shard"
    for arg in ("0","9","-1","4x","2","8"):
        cmd = [sys.argv[1],"--reactor","--file",base,"--replay-depth",arg]
        result = subprocess.run(cmd,timeout=5,capture_output=True)
        reason = b"requires --reactor and SPDK" if arg in ("2","8") else b"invalid numeric option"
        assert result.returncode and reason in result.stderr, result.stderr
    assert not list(Path(tmp).iterdir())

with redirect_stdout(StringIO()) as out:
    d.report()
    d.interrupted()
tables = out.getvalue().strip().split("\n\n")
doc = (ROOT/"docs/replay-depth.md").read_text()
assert len(tables)==4 and all(t in doc for t in tables)
with d.ARCHIVE.open() as f:
    original = json.loads(next(f))
for field,index in (("writes",0),("read_bytes",2),("reads",3),("counts",0),("depth",None),
                    ("generation",None),("keys",None),("delay_us",None),("verified",None),
                    ("replay",0),("replay",1),("replay",2),("replay",3)):
    bad = deepcopy(original)
    if field=="replay":
        bad[field][0][index] += bad["ready_ns"] if index==0 else 1
    elif index is None:
        bad[field] += 1
    else:
        bad[field][index] += 1
    try:
        d.verify(bad,4,1,False,0)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid {field} {index}")

with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp)/"cuts"
    for name,value in (("observed",0),("after",6336),("stopped_seastar",True),("writes",[1,0,0,0])):
        rows = [json.loads(line) for line in d.CUTS.read_text().splitlines()]
        rows[0][name] = value
        path.write_text("".join(json.dumps(r)+"\n" for r in rows))
        try:
            d.interrupted(path)
        except ValueError:
            continue
        raise AssertionError(f"accepted invalid interruption {name}")
