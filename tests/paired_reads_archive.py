# SPDX-License-Identifier: BUSL-1.1
"""Verify paired read evidence against the ledgers and reject altered runs."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from paired_reads_report import ARCHIVE, report, traffic, validate


def reject(fn,*args):
    try:
        with redirect_stdout(StringIO()):
            fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent paired read evidence")


with redirect_stdout(StringIO()) as out:
    rows,runs = report(sys.argv[1])
doc = (root/"docs/paired-reads.md").read_text()
for block in out.getvalue().strip().split("\n\n"):
    assert block in doc

delayed = (ARCHIVE/"delay.txt").read_text().splitlines()
labels = [("native","0"),("native","1"),("seastar","1"),("seastar","0")]
for line,label in zip(delayed,labels,strict=True):
    tag,engine,enabled,length,miss,total = line.split()
    assert tag=="PAIRED" and (engine,enabled)==label and length=="7"
    assert 0<int(miss)<int(total) and int(total)>=250_000_000
    assert (int(miss)<100_000_000)==bool(int(enabled))

assert all(r["GET"]["p99_ns"]>=250000 and r["CAPACITY"]["refused"]==0 for r in rows)
reject(traffic,rows[::-1])
for k in ("mget_paired","mget_reads","mgets"):
    bad = deepcopy(rows)
    bad[1]["info"]["owners"][0][k] -= 1
    reject(traffic,bad)
bad = deepcopy(rows)
bad[0]["arrays"]["times"][0][1] += 1
reject(traffic,bad)

for name,(row,*rest) in runs.items():
    def reject_change(*path):
        bad = deepcopy(row)
        where = bad
        for key in path[:-1]:
            where = where[key]
        where[path[-1]] += 1
        reject(validate,name,bad,*rest)

    reject_change("verification","checked")
    reject_change("verification","pending_previous")
    reject_change("target_start","num_read_ops",0)
    reject_change("passes",0,"read","bytes_written",1)
    reject_change("passes",1,"startup_io","bytes_read",0)
    reject_change("passes",2,"scans",0,"workers")
    reject_change("passes",3,"scans",0,"owners","id_sum",1)
    for k in ("mgets","mget_paired","mget_reads","mget_shared","gets_during_mget","mget_collisions"):
        reject_change("passes",1,"counters",k,1)
