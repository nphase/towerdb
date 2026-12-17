# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the endurance table and reject incomplete or inconsistent windows."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sys
root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from endurance_report import report

log = (root / "docs/results/docker-endurance.txt").read_text()
out = StringIO()
with redirect_stdout(out):
    report(log)
assert out.getvalue().strip() in (root / "docs/operations.md").read_text()
for wrong in (log.split("\n", 1)[1], log.replace("verified=2048", "verified=2047", 1),
              log.replace("copies=71 ", "copies=0 ", 1), log.replace("generation=", "generation=0 x=", 1),
              log.replace("host=", "host=1", 1).replace("logical=", "logical=999", 1)):
    try:
        with redirect_stdout(StringIO()):
            report(wrong)
    except ValueError:
        continue
    raise AssertionError("accepted invalid endurance data")
