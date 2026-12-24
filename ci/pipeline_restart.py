# SPDX-License-Identifier: BUSL-1.1
"""Run the credit-limited client on each runtime and reopen on the other."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

from compact_collision import OPTIONS
from cycle_ledger import replay
from cycle_trial import verify_versions
from durable_report import check
from fill_report import read
from resume_capacity import env, kill, serve, target
from step_trial import digest

KEYS = 120


def run(root,seastar,depth):
    images = {root/f"disk{i}":uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(),0,512*4096)
    folder = root/f"cycle-pipeline-restart-{int(seastar)}-{depth}"
    folder.mkdir()
    with target(root,images,"live"):
        with serve(1,*OPTIONS,"--initialize","--dense-index","--pace-groups","--scale-reclaim",
                   "--resume-gets","maintenance","--coalesce-reclaim-reads","--reuse-reclaim-reads",
                   limit=KEYS,seastar=seastar) as (proc,client):
            cmd = ["taskset","-c","10,11","./latency","--trace-client","--churn-ms","100",
                   "--windows","--pipeline-depth",str(depth),"--poll-workers","2","--auth",
                   "6380","20","16000","2",str(KEYS)]
            with (folder/"client").open("xb") as out:
                subprocess.run(cmd,env=env,stdout=out,timeout=45,check=True)
            end = client.info()
            kill(proc)
    (folder/"result").write_text(json.dumps(dict(case=folder.name)))
    row = read(folder)
    _,versions,ledger = replay(row)
    check(row["VERSIONS"] == {f"k{i}":v for i,v in enumerate(versions)} and
          row["plan"]["pipeline_depth"] == depth and end["durability"] == "durable" and
          not end["storage_refusals"], "runtime workload")
    time.sleep(.12)
    with target(root,images,"cold"):
        with serve(1,"--ring","--ring-start-pct","95",limit=KEYS,seastar=not seastar) as (proc,client):
            check(client.info()["commit_generations"] >= end["commit_generations"], "lost generation")
            checked = sum(verify_versions(client,versions,True))
            kill(proc)
    return dict(seastar=seastar,depth=depth,reopened_seastar=not seastar,checked=checked,
                log=digest(folder/"client"),ledger=ledger,wraps=end["ring_wraps"],
                cleanups=end["ring_async_commits"],gets=row["GET"]["samples"],sets=row["SET"]["samples"],
                expired=row["GET_MISS"]["samples"],refused=row["CAPACITY"]["refused"],**row["PIPELINE"])


if __name__ == "__main__":
    for seastar in (False,True):
        for depth in (1,16):
            with tempfile.TemporaryDirectory() as tmp:
                print(json.dumps(run(Path(tmp),seastar,depth),sort_keys=True),flush=True)
