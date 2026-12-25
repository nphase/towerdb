# SPDX-License-Identifier: BUSL-1.1
"""Cross-check partial reads, fixed batches, live traffic and cross-runtime recovery."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from array_sector_report import report, sockets, traffic, validate


def reject(fn,*args):
    try:
        with redirect_stdout(StringIO()):
            fn(*args)
    except ValueError:
        return
    raise AssertionError("inconsistent sector evidence accepted")


with redirect_stdout(StringIO()) as out:
    cold,live,runs = report(sys.argv[1])
doc = (root/"docs/array-sectors.md").read_text()
for block in out.getvalue().strip().split("\n\n"):
    assert block in doc
reject(sockets,cold[:-1])
for key in ("mget_read_bytes","mget_trimmed_reads","mget_bytes_saved","mget_shared","mget_paired"):
    bad = deepcopy(cold)
    bad[2][key] += 1
    reject(sockets,bad)
reject(traffic,live[::-1])
bad = deepcopy(live)
for owner in bad[1]["info"]["owners"]:
    owner["mget_read_bytes"] += owner["mget_bytes_saved"]
    owner["mget_bytes_saved"] = owner["mget_trimmed_reads"] = 0
reject(traffic,bad)
bad = deepcopy(live)
bad[1]["info"]["sector_gets"] = 0
reject(traffic,bad)
for key in ("mget_trimmed_reads","mget_read_bytes","mget_bytes_saved","get_sector_bytes"):
    bad = deepcopy(live)
    bad[2]["info"]["owners"][1][key] += 1
    reject(traffic,bad)

for name,(row,*rest) in runs.items():
    def change(*path,delta=1):
        bad = deepcopy(row)
        obj = bad
        for k in path[:-1]:
            obj = obj[k]
        obj[path[-1]] += delta
        reject(validate,name,bad,*rest)

    change("sector_bytes")
    change("verification","checked")
    change("verification","pending_previous")
    change("passes",5,"scans",0,"bytes_read",1,delta=512)
    change("passes",4,"read","bytes_written",2,delta=4096)
    change("passes",1,"counters","mget_read_bytes",0,delta=512)
    change("passes",6,"counters","mget_bytes_saved",1,delta=512)
    change("passes",2,"counters","get_bytes_saved",2,delta=512)
    change("passes",3,"counters","mget_trimmed_reads",1)
    change("passes",5,"counters","get_sector_bytes",3)
    # Even a page-aligned change that implies plausible local savings
    # must agree with the same untrimmed, single-worker read plan.
    change("passes",1,"counters","mget_bytes_saved",0,delta=4096)
    assert row["read"]["bytes_written"]==[0]*4
    base = sum(row["passes"][0]["scans"][0]["bytes_read"])
    reduced = sum(row["passes"][1]["scans"][0]["bytes_read"])
    assert reduced*2<base
