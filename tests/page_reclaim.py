# SPDX-License-Identifier: BUSL-1.1
"""Check the cleanup report against the archive and reject inconsistent counters."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(root/"ci"))
from page_reclaim_report import ARCHIVE, ORDER, backlog, laps, report, validate


def rejects(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent cleanup evidence")


with tempfile.TemporaryDirectory() as tmp:
    cmd = [sys.argv[2],"--reactor","--file",Path(tmp)/"shard","--ring","--pack-reclaim-window"]
    result = subprocess.run(cmd,timeout=5,capture_output=True)
    assert result.returncode and b"--pack-reclaim-window requires --reclaim-by-page" in result.stderr
    for flags in ([],["--wide-reclaim","--coalesce-reclaim"],["--coalesce-reclaim","--wide-reclaim"]):
        cmd = [sys.argv[2],"--reactor","--file",Path(tmp)/"shard","--reclaim-by-page",*flags]
        result = subprocess.run(cmd,timeout=5,capture_output=True)
        assert result.returncode and b"--reclaim-by-page requires --coalesce-reclaim" in result.stderr, result.stderr
    assert not list(Path(tmp).iterdir())

seconds = [dict(second=i+1,backlog=n,gets=100,late=i+1,own_late=i)
           for i,n in enumerate((999,1000,1200,5,0,1000))]
assert backlog(seconds)==["2–4, 6–6",15,11,2,6,2,1]
rejects(backlog,seconds[1:4])

with redirect_stdout(StringIO()) as output:
    runs = report(sys.argv[1])
tables = output.getvalue().strip().split("\n\n")
doc = (root/"docs/page-reclaim.md").read_text()
assert tuple(runs)==ORDER and len(tables)==7 and all(t in doc for t in tables)
for name,(row,shape,prep,v) in runs.items():
    rejects(validate,name,dict(row,cleanup_window="reuse" if name.startswith("four") else "four"),shape,prep,v)
    rejects(validate,name,dict(row,policy="shared"),shape,prep,v)
    paths = [("verification","checked"),("read","bytes_written",0),("recovered",2,"keys"),
             ("initial_device","bytes_written",3),("initial_io","owners",1,"nvme_read_pending"),
             ("loaded_io","owners",2,"nvme_descriptor_commands")]
    if name=="cut":
        paths.extend([("cut_second",),("startup","keys"),("verification","pending_published")])
        rejects(validate,name,dict(row,settled_io={}),shape,prep,v)
    else:
        assert v["replies"]==960000 and v["acknowledged_sets"]==144130
        paths.extend([("written","num_read_ops",1),("publication",0,"joined_sets"),
                      ("completed",0,2,"ring_retired_pages")])
        fields = ["nvme_read_slow_gap","nvme_flush_commands","nvme_descriptor_pending",
                  "nvme_data_commands","ring_reclaim_read_pages","ring_reclaim_reused_pages",
                  "ring_async_extents","ring_async_reads_saved","ring_async_writes"]
        if name.startswith("pages"):
            fields.extend(["ring_page_extended_commits","ring_page_extra_extents"])
        paths.extend(("settled_io","owners",0,k) for k in fields)
    for path in paths:
        bad = deepcopy(row)
        dst = bad
        for k in path[:-1]:
            dst = dst[k]
        dst[path[-1]] ^= 1<<50
        rejects(validate,name,bad,shape,prep,v)
    bad = deepcopy(row)
    bad["loaded_io"]["settings"]["reclaim_by_page"] = name.startswith("pages")
    rejects(validate,name,bad,shape,prep,v)

cases = [json.loads(line) for line in (ARCHIVE/"laps.jsonl").read_text().splitlines()]
binary = runs["pages"][0]["binaries"]["towerd"]
rejects(laps,cases[:-1],binary)
rejects(laps,list(reversed(cases)),binary)
for k in ("ring_page_extra_extents","ring_async_writes","ring_reclaim_reused_pages","nvme_flush_commands"):
    bad = deepcopy(cases)
    bad[1]["end"][k] += 1
    rejects(laps,bad,binary)
bad = deepcopy(cases)
bad[2]["cold_writes"][0] = 4096
rejects(laps,bad,binary)
bad = deepcopy(cases)
bad[6]["full"] = False
rejects(laps,bad,binary)
bad = deepcopy(cases)
bad[7]["end"]["ring_page_extended_commits"] = 1
rejects(laps,bad,binary)
for i in (2,5,7):
    bad = deepcopy(cases)
    bad[i]["images"][0] = "ff"*32
    rejects(laps,bad,binary)
