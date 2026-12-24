# SPDX-License-Identifier: BUSL-1.1
"""Measure conditional inserts on equal SPDK controller sets, then kill and verify."""
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

from insert_trial import run, progress, LIMIT, OWNERS
from mset_report import COUNT, STEP, ORDER
from route_capacity import parse, plan


if __name__ == "__main__":
    state = progress.Progress(LIMIT-COUNT, COUNT, STEP, secrets.token_bytes(32))
    scan = parse(subprocess.check_output(["./route_counts", str(state.first), str(COUNT), "4"]))
    layout = plan(scan["bins"], OWNERS)
    counts = layout["counts"]
    with Path(sys.argv[1]).open("x") as out:
        for pollers, combine in ORDER + ORDER[::-1]:
            with tempfile.TemporaryDirectory(dir="/tmp") as name:
                row = run(Path(name), "MSETNX", state, counts, combine=combine,
                          pages=layout["pages"], pollers=pollers)
                print(json.dumps(row, sort_keys=True), file=out, flush=True)
