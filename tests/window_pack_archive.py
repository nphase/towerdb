# SPDX-License-Identifier: BUSL-1.1
"""Recalculate the window packing comparison and check rejection of invalid evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
from inspect import signature
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from window_pack_report import ARCHIVE, ORDER, PLAN, report, runtimes, validate
from sparse_epoch_trial import exercise, trial_options


def reject(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("inconsistent packing evidence accepted")


options = "out --continuous --page-policy separate --pipeline-depth 16 --pack-window".split()
for extra in ("","--drain","--reclaim-window pages","--drain --reclaim-window reuse"):
    reject(trial_options,options+extra.split())
args = trial_options(options+"--drain --reclaim-window pages".split())
signature(exercise).bind(Path("/unused"),**args)
assert args["p"]==PLAN and args["pack_window"] and args["depth"]==16 and args["drain"]

with redirect_stdout(StringIO()) as output:
    runs = report(sys.argv[1])
doc = (root/"docs/window-pack.md").read_text()
tables = output.getvalue().strip().split("\n\n")
assert tuple(runs)==ORDER and len(tables)==5 and all(t in doc for t in tables)
for name,(row,shape,prep,v) in runs.items():
    assert v["replies"]==960000 and v["acknowledged_sets"]==144130
    reject(validate,name,dict(row,policy="joined"),shape,prep,v)
    reject(validate,name,dict(row,cleanup_window="reuse"),shape,prep,v)
    reject(validate,name,row,shape,prep,dict(v,pipeline_depth=4))
    for keys in (("packing","enabled"),("packing","owners",1,0),("packing","owners",2,1),
                 ("verification","checked"),("read","bytes_written",1),("written","bytes_written",0),
                 ("publication",2,"ring_async_commits"),("settled_io","owners",0,"nvme_flush_commands")):
        wrong = deepcopy(row)
        obj = wrong
        for k in keys[:-1]:
            obj = obj[k]
        obj[keys[-1]] += 100000000
        reject(validate,name,wrong,shape,prep,v)

cases = [json.loads(line) for line in (ARCHIVE/"runtime.jsonl").read_text().splitlines()]
binary = runs["ordered1"][0]["binaries"]["towerd"]
reject(runtimes,cases[:-1],binary)
reject(runtimes,cases[::-1],binary)
for key in ("ring_window_pages_saved","ring_repacked_windows","ring_relocated_pages",
            "ring_async_extents","nvme_descriptor_commands","pack_reclaim_window"):
    wrong = deepcopy(cases)
    wrong[7]["end"][key] += 1
    reject(runtimes,wrong,binary)
wrong = deepcopy(cases)
wrong[3]["images"][0] = wrong[2]["images"][0]
reject(runtimes,wrong,binary)
