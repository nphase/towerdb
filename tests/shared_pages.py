# SPDX-License-Identifier: BUSL-1.1
"""Replay the recorded comparison and check the wait bounds against known requests."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
from random import Random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from shared_page_report import ARCHIVE, ORDER, SSD_NS, TARGET_NS, report, runtimes, validate, wait_bounds


def rejects(action,*args):
    try:
        action(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent evidence")


def test_bounds():
    rng = Random(722)
    # Include ties, exact deadlines, fractional ranks and a heavily
    # queued cohort. These samples keep the true wait for every GET.
    for slow in (0,1,10,50,200):
        for count in (1000,1019,2003):
            samples = []
            for _ in range(count):
                wait = rng.choice([0,TARGET_NS-1,1])
                if rng.randrange(1000)<slow:
                    wait = rng.choice([SSD_NS-1,SSD_NS,SSD_NS+1,5*SSD_NS])
                own = rng.choice([1,TARGET_NS-1,TARGET_NS,TARGET_NS+1,500000])
                if rng.randrange(1000)==0:
                    own = 2*SSD_NS
                samples.append((wait+own,wait,own))
            windows = []
            for pos in range(0,count,250):
                part = samples[pos:pos+250]
                windows.append(dict(gets=len(part),max_ns=max(part)[0],
                                    late=sum(t>=TARGET_NS for t,_,_ in part),
                                    blocked_ns=sum(w for _,w,_ in part)))
            samples.sort(reverse=True)
            own = [t for _,_,t in samples if t>=TARGET_NS]
            v = dict(deadlines=dict(gets=count),p99_ns=samples[count//100][0],
                     p999_ns=samples[count//1000][0],
                     timing=dict(after_get=sum(w>0 for _,w,_ in samples),after_set=0),
                     no_prior_wait=dict(late_lower=len(own),late_upper=len(own),
                                        late_gets=dict(dispatch_ns=0,rtt_ns=sum(own))))
            _,n,mostly,rank,volume,prior = wait_bounds(v,windows)
            assert 0<=mostly<=sum(5*w>=4*t for t,w,_ in samples[:n])
            assert 0<=max(rank,volume)==prior<=sum(w>=SSD_NS for _,w,_ in samples)


test_bounds()
with redirect_stdout(StringIO()) as output:
    runs = report(sys.argv[1])
doc = (root/"docs/shared-pages.md").read_text()
tables = output.getvalue().strip().split("\n\n")
assert tuple(runs)==ORDER and len(tables)==5 and all(t in doc for t in tables)
for name,(row,shape,prep,v) in runs.items():
    changes = [("verification","checked"),("read","bytes_written",1),
               ("recovered",2,"keys"),("cut_second",)]
    if name=="cut":
        changes.extend([("observed",1,0),("startup","pack_reclaim_set")])
        rejects(validate,name,dict(row,publication=[]),shape,prep,v)
    else:
        assert v["replies"]==960000 and v["acknowledged_sets"]==144130
        changes.extend([("written","bytes_written",0),("publication",0,"joined_sets"),("publication",1,"mset_pages"),
                        ("publication",2,"ring_repack_splits"),("completed",0,0,"ring_retired_pages"),
                        ("settlement","confirmed",1,"inflight"),("recovered",1,"commit_generations")])
        if row["policy"]=="shared":
            changes.append(("publication",3,"ring_packed_sets"))
    for path in changes:
        bad = deepcopy(row)
        dst = bad
        for k in path[:-1]:
            dst = dst[k]
        dst[path[-1]] ^= 1<<30
        if path[0]=="observed":
            dst[path[-1]] = 0
        rejects(validate,name,bad,shape,prep,v)
runtime = [json.loads(s) for s in (ARCHIVE/"burst.jsonl").read_text().splitlines()]
for k in ("packed","cold_writes","shared"):
    bad = deepcopy(runtime)
    bad[1][k] = 999999
    rejects(runtimes,bad,runs["shared"][0]["binaries"]["towerd"])
