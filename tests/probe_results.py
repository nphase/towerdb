# SPDX-License-Identifier: BUSL-1.1
"""Cross-check GET credits and the preload, leaders and followers on each owner."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from probe_report import report


def reject(rows):
    with redirect_stdout(StringIO()):
        try:
            report(rows)
        except ValueError:
            return
    raise AssertionError("incorrect probe counts accepted")


rows = list(map(json.loads, (repo / "docs/results/docker-probes.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/probes.md").read_text()
reject(rows[1:])
control = rows[0]["info"]["owners"][0]
enabled = rows[1]["info"]["owners"][0]
for item, key, wrong in (
    (control, "probe_reads", 1), (control, "gets_during_probe", 1),
    (enabled, "gets_during_probe", -1), (enabled, "gets_during_probe", enabled["async_gets"]+1),
    (enabled, "probe_reads", enabled["probe_reads"]-1), (enabled, "joined_sets", -1),
    (enabled, "joined_sets", enabled["joined_sets"]+1), (rows[1]["info"], "async_probes", 0),
    (rows[5]["work"][0]["calls"], "source_probe", 0),
):
    original, item[key] = item[key], wrong
    reject(rows)
    item[key] = original
