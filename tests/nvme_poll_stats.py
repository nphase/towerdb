# SPDX-License-Identifier: BUSL-1.1
"""Check the operator's offline INFO comparison against injected I/O pauses."""
from copy import deepcopy
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from nvme_poll_report import ARCHIVE, calibration, report
from nvme_poll import compare, difference, parse, KINDS


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent poll timing")


def capture(row,reads):
    # Replay the real read counters with no traffic in the other classes.
    fields = ["# Server","towerdb_version:0.1","durability:durable","nvme_stats:1",
              "nvme_poll_stats:1",f'shards:{row["owners"]}']
    for i in range(row["owners"]):
        prefix = f"reactor_{i}_" if row["owners"]>1 else ""
        for kind in KINDS:
            for k,n in reads.items():
                val = n if kind=="read" and i==row["owner"] else 0
                fields.append(f"{prefix}nvme_{kind}_{k}:{val}")
    return "\r\n".join(fields)+"\r\n"


rows = [json.loads(l) for l in (ARCHIVE/"cal.jsonl").read_text().splitlines()]
binary = rows[0]["binary"]
with redirect_stdout(StringIO()) as buffer:
    result = report()
assert len(result)==12 and buffer.getvalue().strip() in (root/"docs/nvme-poll.md").read_text()
reject(calibration,rows[:2],binary)
reject(calibration,rows[::-1],binary)
for key,value in (("post_ns",0),("age",1),("hold",False),("ops",[1,1,1,1])):
    wrong = deepcopy(rows)
    wrong[2]["trials"][1][key] = value
    reject(calibration,wrong,binary)

with tempfile.TemporaryDirectory() as folder:
    before,after = (Path(folder)/name for name in ("before","after"))
    for r in rows:
        samples = r["trials"]
        a,b = samples[0]["before"],samples[-1]["end"]
        check = difference(a,b)
        assert check["commands"]==check["slow"]==check["consumed"]==4
        for key in ("submit_ns","outside_ns","prior_polls_ns","final_poll_ns","handoff_late",
                    "consumed","pending","untimed","slow_prior_half","slow_checks"):
            reject(difference,a,dict(b,**{key:b[key]+10**12}))
        reject(difference,b,a)
        first,last = capture(r,a),capture(r,b)
        reject(parse,first.replace("nvme_poll_stats:1","nvme_poll_stats:0"))
        reject(parse,first+"shards:1\n")
        reject(parse,first.replace("nvme_read_checks:","nvme_read_checks:-"))
        x,y = parse(first),parse(last)
        reject(compare,x,dict(y,shards=r["owners"]+1))
        key = ("reactor_0_" if r["owners"]>1 else "")+"nvme_flush_total_ns"
        reject(compare,x,{k:n for k,n in y.items() if k!=key})
        got = compare(x,y)
        assert len(got)==4*r["owners"]
        assert got[4*r["owner"]]==dict(check,owner=r["owner"],kind="read")
        before.write_bytes(first.encode())
        after.write_bytes(last.encode())
        args = [sys.executable,"-B",str(root/"tools/nvme_poll.py"),str(before),str(after)]
        assert json.loads(subprocess.check_output([*args,"--json"]))==got
        assert len(subprocess.check_output(args).splitlines())==len(got)+1
        after.write_text("nvme_stats:1\n")
        bad = subprocess.run(args,capture_output=True)
        assert bad.returncode and b"--nvme-poll-stats" in bad.stderr and not bad.stdout
