# SPDX-License-Identifier: BUSL-1.1
"""Interrupt coalesced conditional inserts and reconcile the unfinished checkpoint."""
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from resume_capacity import OWNERS, run
from resume_report import report
from route_capacity import LIMIT, parse, plan


if __name__ == "__main__":
    count = 262144
    scan = parse(subprocess.check_output(["./route_counts", str(LIMIT-count), str(count), "4"]))
    pages = plan(scan["bins"], OWNERS)["pages"]
    with Path(sys.argv[1]).open("x") as out, TemporaryDirectory(dir="/tmp") as tmp:
        row = run(Path(tmp), Path(tmp), count, pages, 65536, 60, combine=True)
        print(json.dumps(row), file=out)
        report(row)
