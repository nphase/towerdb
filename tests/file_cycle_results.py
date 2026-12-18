# SPDX-License-Identifier: BUSL-1.1
"""Rebuild grouped loads and replay every scheduled mutation from the retained data."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from file_cycle_report import report, validate

rows = [json.loads(line) for line in (repo/"docs/results/docker-file-cycle.jsonl").read_text().splitlines()]
assert [r["case"] for r in rows] == ["cycle-file-" + name for name in
    ("nx1", "million1", "nx2", "old1", "new1", "new2", "old2", "old3", "read1", "read2", "old4")]
assert [r.get("coherent_info", False) for r in rows] == [
    False, False, True, False, True, True, False, False, True, True, False]
assert [r["info_sampler"] for r in rows[-4:]] == ["prior", "reader", "reader", "prior"]
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo/"docs/file-cycle.md").read_text()


def reject(row, data, name, wrong):
    prior = data[name]
    data[name] = wrong
    try:
        validate(row)
    except ValueError:
        pass
    else:
        raise AssertionError(f"invalid {name} accepted")
    finally:
        data[name] = prior


assert len({r["digest"] for r in rows if r["plan"]["keys"] == 16000}) == 1
r = rows[0]
for data, name in [(r["plan"], "preload_owners"), (r["PRELOAD"], "groups"),
                   (r["initial"][0], "pages"), (r["checked"], 0),
                   (r["before"], "pages_written"), (r["before"]["owners"][0], "async_commits"),
                   (r["end"], "commit_generations"), (r["end"]["owners"][0], "joined_sets"),
                   (r["model"][1], "expired"), (r["CAPACITY"], "refused"),
                   (r["GET_LATE"], "both"), (r["windows"][0], "blocked_ns")]:
    reject(r, data, name, data[name] + 1)
reject(r, r, "digest", "0" * 64)
reject(r, r["written"], 0, 0)
reject(r, r, "reopened", r["end"]["commit_generations"])
# The legacy pilot exposed a real one-publication difference. A report
# generated with the new sampler must reconcile exactly, even while busy.
r["coherent_info"] = False
reject(r, r, "coherent_info", True)
