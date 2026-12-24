# SPDX-License-Identifier: BUSL-1.1
"""Compare full-value loads and reopen each in the other slot width."""
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

from insert_trial import run, progress, LIMIT, OWNERS, STEP
from route_capacity import parse, plan


if __name__ == "__main__":
    count = 262144
    state = progress.Progress(LIMIT-count, count, STEP, secrets.token_bytes(32))
    scan = parse(subprocess.check_output(["./route_counts", str(state.first), str(count), "4"]))
    layout = plan(scan["bins"], OWNERS)
    with Path(sys.argv[1]).open("x") as out:
        for compact in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                result = run(Path(tmp), "MSETNX", state, layout["counts"], combine=True,
                             pages=layout["pages"], pollers=1, indexes=(compact, not compact))
                print(json.dumps(result, sort_keys=True), file=out, flush=True)
