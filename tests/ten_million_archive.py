# SPDX-License-Identifier: BUSL-1.1
"""Check the high-fill fixture, interruption ledger and per-rank latency bounds."""
from contextlib import redirect_stdout
from copy import deepcopy
from inspect import signature
from io import StringIO
from pathlib import Path
import random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from ten_million_report import PLAN, PAGES, SSD_FLOOR, TARGET_NS, floor_p99, report, validate, waiting
from sparse_epoch_trial import exercise, trial_options


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent ten-million-key experiment")


args = "out --continuous --page-policy separate --reclaim-window pages --pipeline-depth 16".split()
for extra,keys,pages in (("--sector-scans --ten-million",10_000_000,405504),
                         ("--large-scan --compare-scans",9437184,405504),
                         ("--sector-scans",1048576,45056),
                         ("--paired-scans --pilot",65536,4608)):
    options = trial_options(args+extra.split())
    signature(exercise).bind(Path("/unused"),**options)
    assert options["p"].keys==keys and options["pages"]==pages
    assert options["ten_million"]==(keys==PLAN.keys)
    if options["ten_million"]:
        assert options["paired"] and options["sectors"] and options["p"]==PLAN and pages==PAGES
for extra in ("","--pilot --sector-scans","--paired-scans","--compare-scans","--sector-scans --drain"):
    reject(trial_options,args+["--ten-million"]+extra.split())


def rank(values,d):
    return sorted(values,reverse=True)[len(values)//d]


# Compare conservative estimates with known per-request timings, including
# small samples with no p99.9 allowance, ties and exact deadline boundaries.
rng = random.Random(422)
examples,truth = [],[]
for size in (1,9,99,100,101,999,1000,1001,3201):
    for scale in (0,TARGET_NS,SSD_FLOOR,2_000_000_000):
        waits = [rng.randrange(scale+1) for _ in range(size)]
        sent = [x+rng.randrange(20) for x in waits]
        latency = [x+rng.randrange(1,10000) for x in sent]
        row = dict(gets=size,late=sum(x>=TARGET_NS for x in latency),blocked_ns=sum(waits),
                   max_ns=max(latency),p99_ns=rank(latency,100),p999_ns=rank(latency,1000),
                   dispatch_p99_ns=rank(sent,100))
        for threshold in (1,TARGET_NS-1,TARGET_NS,SSD_FLOOR,max(waits)+1):
            assert 0<=waiting(row,threshold)<=sum(x>=threshold for x in waits)
        assert floor_p99([row])<=rank(waits,100)
        examples.append(row)
        truth.extend(waits)
assert floor_p99(examples)<=rank(truth,100)
for n in (1,100,1000):
    exact = dict(gets=n,late=n,blocked_ns=n*SSD_FLOOR,dispatch_p99_ns=SSD_FLOOR,
                 p99_ns=SSD_FLOOR,p999_ns=SSD_FLOOR,max_ns=SSD_FLOOR)
    assert floor_p99([exact])==SSD_FLOOR and waiting(exact,SSD_FLOOR)==n
    reject(waiting,dict(exact,blocked_ns=n*SSD_FLOOR+1),SSD_FLOOR)

with redirect_stdout(StringIO()) as out:
    row,shape,prep,ledger,expected,seconds = report(sys.argv[1])
doc = (root/"docs/ten-million.md").read_text()
for block in out.getvalue().strip().split("\n\n"):
    assert block in doc
for path in (("plan","keys"),("pages",),("verification","checked"),("verification","pending_previous"),
             ("recovered",0,"keys"),("memory","loaded","VmHWM"),("passes",1,"memory","verified","VmRSS"),
             ("passes",2,"scans",0,"workers"),("passes",0,"read","bytes_written",3),
             ("passes",1,"counters","mget_bytes_saved",0),("passes",2,"counters","mget_reads",3)):
    bad = deepcopy(row)
    obj = bad
    for k in path[:-1]:
        obj = obj[k]
    obj[path[-1]] += 1
    reject(validate,bad,shape,prep,ledger,expected,seconds)
reject(validate,row,shape,prep,ledger,dict(expected,high=0),seconds)
reject(validate,row,shape,prep,ledger,expected,seconds[:-1])
assert all(sum(r["scans"][0]["owners"]["checked"])+sum(r["scans"][0]["owners"]["skipped"])==PLAN.keys
           for r in row["passes"])
