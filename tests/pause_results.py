# SPDX-License-Identifier: BUSL-1.1
"""Guard the unmodified schedule, thread clock coverage and delayed-lane accounting."""
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from pause_report import catch_up, report
from route_report import routes
from stall_report import ClientRequest


def reject(fn, *args):
    with redirect_stdout(StringIO()):
        try:
            fn(*args)
        except ValueError:
            return
    raise AssertionError("invalid pause record accepted")


# Never infer recovery from the last response when no successor exists.
def lane(*finishes):
    return [ClientRequest(1, j, "GET", 10*j, 10*j, t) for j, t in enumerate(finishes)]


assert catch_up(lane(11, 20, 23), 0, 1) == 1
assert catch_up(lane(11, 21, 22), 0, 1) is None
assert catch_up(lane(10, 11), 0, 1) == 0
assert catch_up(lane(21, 11, 37, 32, 45, 54), 0, 2) == 2

gap = """OWNERS 2
OWNER_0 GAP 1 20000001 10000
OWNER_1 GAP 10000001 11000001 1000010
OWNER_1 MAINT 10000000 10500001 1 0
CPU_END 2
MAINT_END 1
"""
p = routes(gap, 2)[-1]
assert p[0]["long_low_cpu"] == p[0]["long_concurrent"] == 1
assert p[1]["over_wall"] == 1 and p[1]["copy_ns"] == 500000
for old, new in (("1000010", ""), ("1000010", "-1"), ("CPU_END 2", "CPU_END 1"),
                 ("CPU_END 2", ""), ("CPU_END 2", "CPU_END 2\nCPU_END 2")):
    reject(routes, gap.replace(old, new), 2)

rows = list(map(json.loads, (repo / "docs/results/docker-pause.jsonl").read_text().splitlines()))
with redirect_stdout(StringIO()) as table:
    report(rows)
assert table.getvalue().strip() in (repo / "docs/pause.md").read_text()
reject(report, rows[:-1])
s = rows[5]["recovery"]
p = rows[5]["trace"]["polling"][0]
for item, key, wrong in (
    (rows[0], "client_cpu_ns", 0), (rows[0]["info"], "errors", 1),
    (rows[0]["info"], "aof", 1), (rows[0]["info"], "gets", 163121),
    (s, "end", s["begin"] + 2000000), (s, "caught", s["begin"]),
    (s, "blocked", 9), (s, "already_blocked", 2000000),
    (s["other_chains"], "occupied", 0),
    (p, "long_copy_ns", p["long_wall_ns"]+1),
    (p, "copy_ns", p["total_ns"]+1), (p, "cpu_ns", -1),
    (p, "long_low_cpu", p["over_10ms"]+1),
    (p, "long_concurrent", p["over_10ms"]+1)
):
    original, item[key] = item[key], wrong
    reject(report, rows)
    item[key] = original
