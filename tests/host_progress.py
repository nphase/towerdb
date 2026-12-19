# SPDX-License-Identifier: BUSL-1.1
"""Check causal markers and conservative host-time bounds across clock domains."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import host_progress as hp


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("incorrect host evidence accepted")


samples = [[80, 100, 120], [180, 200, 220], [280, 300, 320], [380, 400, 420]]
assert hp.measure(150, 350, samples, [210, 310]) == dict(
    guest=2, turns=1, silent_ns=100, host=6, host_span_ns=140)
assert hp.measure(200, 300, samples, [])["guest"] == 0
# A request spanning the entire guest gap provides no in-guest progress
# evidence. Independent host wakeups can still lie inside the interval.
pause = [[80, 100, 120], [140, 400, 430], [480, 500, 520]]
assert hp.measure(150, 350, pause, [180, 210, 310]) == dict(
    guest=0, turns=0, silent_ns=200, host=3, host_span_ns=130)
reject(hp.measure, 50, 350, samples, [])
reject(hp.measure, 150, 350, samples, [235])
reject(hp.measure, 150, 350, samples, [210, 205])
reject(hp.clocks, [[0, 100, 5], [4, 101, 6]])
reject(hp.clocks, [[0, 100, 1], [110, 200, 112]])
reject(hp.clocks, [[0, 100, 1], [91, 200, 92]])

# Generate a piecewise clock with changing rate at the assumed limits.
# No wakeup counted by the inner bound may lie outside actual host time.
rng = random.Random(901)
for _ in range(200):
    host = [rng.randrange(10**14, 10**16)]
    for i in range(50):
        host.append(host[-1]+rng.choice([95, 105]))
    stamps = [[host[i]-rng.randrange(1, 100), i*100, host[i]+rng.randrange(1, 100)]
              for i in range(0, 51, 5)]
    a, b = sorted(rng.sample(range(1, 50), 2))
    ticks = host[::5]
    stats = hp.measure(a*100, b*100, stamps, ticks)
    actual = sorted(t for t in [*ticks, *(x for p, _, q in stamps for x in (p, q))]
                    if host[a] < t < host[b])
    assert stats["host"] <= len(actual)
    assert stats["host_span_ns"] <= (actual[-1]-actual[0] if actual else 0)
    assert stats["guest"] == sum(a < i < b for i in range(0, 51, 5))

rows = [json.loads(line) for line in (repo/"docs/results/docker-host-progress.jsonl").read_text().splitlines()]
with redirect_stdout(StringIO()) as table:
    hp.report(rows)
assert table.getvalue().strip() in (repo/"docs/host-progress.md").read_text()
reject(hp.report, rows[:-1])
reject(hp.verify, rows[1], 2, True)
reject(hp.verify, rows[0], 2, False)
example = next(r for r in rows if r.get("host", {}).get("events"))
bad = deepcopy(example)
bad["host"]["events"][0]["stats"]["guest"] += 1
reject(hp.verify, bad, bad["row"]["cache_trial"], True)
