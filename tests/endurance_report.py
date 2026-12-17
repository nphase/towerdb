# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the endurance table and reject incomplete or inconsistent windows."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sys
root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from endurance_report import report
from ring_report import replay, report as density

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


def mixed(name):
    source = (root / f"docs/results/docker-packed-churn{name}.txt").read_text()
    with redirect_stdout(StringIO()) as table:
        rows = density(source, mixed=True)
    assert table.getvalue().strip() in (root / "docs/packing.md").read_text()
    return source, rows


_, first = mixed("")
source, repeat = mixed("-repeat")
for a, b in zip(first, repeat):
    assert set(b) - set(a) == {"first_refusal", "last_refusal"}
    assert all(a[k] == b[k] for k in a if k != "elapsed_ns")
packed = [r for r in repeat if r["pack"]]
single = [r for r in repeat if not r["pack"]]
assert sum(r["refused"] for r in single) == 200476
assert sum(r["refused"] for r in packed) == 5
near_full, = [r for r in packed if r["refused"]]
assert near_full["first_refusal"] == 284 and near_full["last_refusal"] == 859
assert (near_full["small"], near_full["medium"], near_full["large"]) == (9910, 9923, 10272)
assert all(not r["refused"] for r in packed if r["fill"] < 99 or r["number"] > 1)
for field, value in (("saved", 1), ("small", 9911), ("medium", 0), ("large", 0),
                     ("first_refusal", 1), ("last_refusal", 1), ("extents", 0),
                     ("initial", 4110), ("pack", 1), ("logical", 1), ("host", 1)):
    before, tail = source.split(" " + field + "=", 1)
    bad = before + " " + field + "=" + str(value) + " " + tail.split(" ", 1)[1]
    try:
        with redirect_stdout(StringIO()):
            density(bad, mixed=True)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid mixed-size {field}")


source = (root / "docs/results/docker-replay-fill.txt").read_text()
assert len(source.splitlines()) == 8
with redirect_stdout(StringIO()) as table:
    replay(source)
assert table.getvalue().strip() in (root / "docs/packing.md").read_text()
for wrong in (source.split("\n", 1)[1], source.replace("verified=2048", "verified=2047", 1),
              source.replace("first=284", "first=285", 1), source.replace("ops=8192", "ops=8193", 1),
              source.replace("witnesses_accepted=5", "witnesses_accepted=4", 1),
              source.replace("hits=0", "hits=1", 1), source.replace("saved=0", "saved=1", 1)):
    try:
        with redirect_stdout(StringIO()):
            replay(wrong)
    except ValueError:
        continue
    raise AssertionError("accepted invalid SPDK replay")
