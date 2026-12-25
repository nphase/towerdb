# SPDX-License-Identifier: BUSL-1.1
"""Rebuild the mixed-width verification report and perturb independent checks."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from sparse_scan_report import MASK, PLANS, coverage, report, retired, validate


def rejects(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent sparse scan evidence")


# Exercise the protocol's modular totals at the capacity and version
# limits without suggesting these synthetic counters represent I/O.
keys = 100_000_000_000
skip = 1024
checksum = keys*(1<<43)
parts = [0,keys-skip,keys,skip,(keys-skip+6)//7,(keys*(keys-1)//2)&MASK,checksum&MASK]
args = keys,1,4,keys,skip,checksum
assert coverage(" ".join(map(str,parts)),*args)["checked"]==[keys-skip]
for i in range(len(parts)):
    bad = parts.copy()
    bad[i] += 1000
    rejects(coverage," ".join(map(str,bad)),*args)
rejects(coverage,"",*args)

with redirect_stdout(StringIO()) as output:
    runs = report(sys.argv[1])
tables = output.getvalue().strip().split("\n\n")
doc = (root/"docs/sparse-scan.md").read_text()
assert list(runs)==list(PLANS) and len(tables)==3 and all(t in doc for t in tables)
for name,(row,*fixed) in runs.items():
    first = next(i for i,s in enumerate(row["scans"]) if s["workers"])
    assert min(retired(row))>0
    rejects(validate,name,dict(row,scans=row["scans"][:-1]),*fixed)
    rejects(validate,name,dict(row,verifier="00"),*fixed)
    tests = [("read","bytes_written",0),("startup_io","bytes_read",1),("verification","checked"),
             ("loaded_io","owners",0,"nvme_data_commands"),("scans",first,"elapsed_ns"),
             ("scans",first,"num_read_ops",2),("scans",first,"workers"),("recovered",3,"keys")]
    if name!="full":
        tests.extend([("verification","pending_published"),("verification","pending_observed",0,1)])
    tests.extend(("scans",first,"owners",field,1) for field in row["scans"][first]["owners"])
    for path in tests:
        bad = deepcopy(row)
        dst = bad
        for k in path[:-1]:
            dst = dst[k]
        dst[path[-1]] ^= 1<<55
        rejects(validate,name,bad,*fixed)
    # Preserve totals but assign a version to the wrong owner.
    bad = deepcopy(row)
    sums = bad["scans"][first]["owners"]["version_sum"]
    sums[1] += 1
    sums[0] -= 1
    rejects(validate,name,bad,*fixed)
assert runs["large"][-1]["high"]>0
