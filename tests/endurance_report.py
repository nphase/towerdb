# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the endurance table and reject incomplete or inconsistent windows."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sys
root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from endurance_report import report
from ring_report import report as density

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


measurements = root / "docs/results/docker-ring-density.txt"
if measurements.exists():
    for version in ("before", "resume"):
        fixture = root / f"docs/results/docker-ring-density-{version}.txt"
        with redirect_stdout(StringIO()) as table:
            density(fixture.read_text())
        assert table.getvalue().splitlines()[-1] in (root / "docs/ring.md").read_text()
    log = measurements.read_text()
    with redirect_stdout(StringIO()) as table:
        density(log)
    assert table.getvalue().strip() in (root / "docs/ring.md").read_text()
    for field in ("ops", "updates", "refused", "verified", "span", "number", "generation",
                  "initial", "final", "gap", "end_gap", "retired", "moved", "released",
                  "scanned", "copies", "logical", "host"):
        before, tail = log.split(field + "=", 1)
        value, after = tail.split(" ", 1)
        wrong = 0 if field == "copies" else int(value) + 1
        bad = before + field + "=" + str(wrong) + " " + after
        try:
            with redirect_stdout(StringIO()):
                density(bad)
        except ValueError:
            continue
        raise AssertionError("accepted wrong field " + field)
