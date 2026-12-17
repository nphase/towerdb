# SPDX-License-Identifier: BUSL-1.1
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from checkpoint_report import sparse, traffic

results = root / "docs/results"
bench = (results / "docker-checkpoint.txt").read_text()
rows = [json.loads(s) for s in (results / "docker-reserve.jsonl").read_text().splitlines()]
doc = (root / "docs/operations.md").read_text()
for f, data in [(sparse, bench), (traffic, rows)]:
    out = StringIO()
    with redirect_stdout(out):
        f(data)
    assert out.getvalue().strip() in doc

wrong = deepcopy(rows)
wrong[1]["reserved"] = 0
for f, data in [(sparse, bench.replace("reset_steps=6104", "reset_steps=6103", 1)),
                (sparse, bench.split("\n", 1)[1]), (traffic, rows[1:]), (traffic, wrong)]:
    try:
        with redirect_stdout(StringIO()):
            f(data)
    except ValueError:
        continue
    raise AssertionError("accepted invalid checkpoint evidence")
