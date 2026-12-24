# SPDX-License-Identifier: BUSL-1.1
"""Use private SPDK controllers to compare index layouts across restarts."""
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

from compact_collision import trial
from insert_trial import run, progress, LIMIT, OWNERS, STEP
from route_capacity import parse, plan


if __name__ == "__main__":
    folder = Path(sys.argv[1])
    folder.mkdir()
    with (folder/"collisions.jsonl").open("x") as out:
        for runtime in (False, True):
            for dense in (False, True):
                with tempfile.TemporaryDirectory() as tmp:
                    row = trial(Path(tmp), runtime, dense, dense=True)
                    row["dense"] = row.pop("compact")
                    print(json.dumps(row, sort_keys=True), file=out, flush=True)
    count = 262144
    state = progress.Progress(LIMIT-count, count, STEP, secrets.token_bytes(32))
    scan = parse(subprocess.check_output(["./route_counts", str(state.first), str(count), "4"]))
    layout = plan(scan["bins"], OWNERS)
    with (folder/"live.jsonl").open("x") as out:
        for indexes in (("dense", True), (True, "dense")):
            with tempfile.TemporaryDirectory() as tmp:
                row = run(Path(tmp), "MSETNX", state, layout["counts"], combine=True, check_misses=True,
                          pages=layout["pages"], pollers=1, indexes=indexes)
                print(json.dumps(row, sort_keys=True), file=out, flush=True)
