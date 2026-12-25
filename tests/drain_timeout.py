# SPDX-License-Identifier: BUSL-1.1
"""Deadline recovery must retain the ledger and keep the performance trial failed."""
from contextlib import redirect_stdout
from copy import deepcopy
from inspect import signature
from io import StringIO
from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from drain_timeout_report import report, validate, partial
from sparse_epoch_trial import exercise, trial_options, wait_for_drain


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted invalid timeout evidence")


def simulate(expire,status):
    calls = []
    writer = object()

    class Client:
        def wait(self,limit):
            calls.append(("wait",limit))
            if expire and limit==20:
                raise subprocess.TimeoutExpired("latency",limit)
            return status

    result,timeout = wait_for_drain(Client(),writer,20,lambda proc:calls.append(("stop",proc)))
    assert result==status and bool(timeout)==expire
    if expire:
        assert calls==[("wait",20),("stop",writer),("wait",60)]
        assert timeout["status"]==status and timeout["limit_s"]==20
    else:
        assert calls==[("wait",20)]


simulate(False,0)
simulate(True,4)
simulate(True,0)  # The last reply can race with the deadline.
reject(simulate,True,1)
args = "out --continuous --page-policy separate --pipeline-depth 16".split()
for extra in ("--drain-timeout 20","--drain --drain-timeout 20","--drain --poll-stats",
              "--reclaim-window pages --poll-stats","--reclaim-window pages --drain --drain-timeout 0"):
    reject(trial_options,args+extra.split())
args += "--reclaim-window pages --drain".split()
assert trial_options(args)["drain_timeout"]==900
options = trial_options(args+"--poll-stats --drain-timeout 20".split())
signature(exercise).bind(Path("/unused"),**options)
assert options["poll_stats"] and options["drain_timeout"]==20

with redirect_stdout(StringIO()) as output:
    row,shape,prep,v,expected,lines,history = report(sys.argv[1])
doc = (root/"docs/drain-timeout.md").read_text()
tables = output.getvalue().strip().split("\n\n")
assert len(tables)==4 and all(t in doc for t in tables)
reject(partial,[],history,prep)
reject(partial,lines[:-1],history,prep)
reject(partial,lines,history+[{"status":0}],prep)
reject(validate,dict(row,cut_second=0),shape,prep,v,expected)
reject(validate,dict(row,settled_io=row["loaded_io"]),shape,prep,v,expected)
reject(validate,row,shape,prep,dict(v,p99_ns=1),expected)
wrong = deepcopy(row)
# Even a plausible aggregate must cover every reported native batch
# and the separate GETs for uncertain keys on each owner.
scan = wrong["scans"][0]
start = wrong["startup_io"]["num_read_ops"][0]
scan["num_read_ops"][0] = scan["owners"]["batches"][0] + scan["owners"]["skipped"][0] - 1
wrong["read"]["num_read_ops"][0] = start + scan["num_read_ops"][0]
reject(validate,wrong,shape,prep,v,expected)
for keys in (("drain_timeout","limit_s"),("drain_timeout","status"),("read","bytes_written",1),
             ("scans",0,"owners","checked",2),("loaded_io","owners",0,"nvme_data_outside_ns"),
             ("verification","checked"),("verification","pending_published")):
    wrong = deepcopy(row)
    part = wrong
    for k in keys[:-1]:
        part = part[k]
    part[keys[-1]] += 1
    reject(validate,wrong,shape,prep,v,expected)
