# SPDX-License-Identifier: BUSL-1.1
"""Compare cross-host bounds with brute force, simulated clocks and saved endpoint traces."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from itertools import accumulate
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import exchange_bounds as eb


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid exchange accepted")


# A later observation may improve a bound on an earlier event. Include
# tied, reversed and out-of-range timestamps and large clock offsets.
rng = random.Random(2612)
for sign in (-1, 1):
    for rate in (0, 1, 5, 10):
        for _ in range(20):
            server = [rng.randrange(500) for _ in range(55)]
            client = [10**16 + t+rng.randrange(150) for t in server]
            index = eb.Bound(server, client, rate, sign)
            for x in [-50, *server, 700]:
                assert index.at(x) == max(sign*100*(a-b)-rate*abs(x-b) for a, b in zip(client, server))
reject(eb.Bound, [1], [1], 100, -1)
reject(eb.Bound, [], [], 5, 1)
reject(eb.measure, ([0, 1], [10, 11], [50, 90], [51, 91], [52, 92]), {}, 5, None, [0, 0])

# Change clock rate at every tick. A client may see the reply before
# the server's send call returns. Never overcharge any later arrival.
for _ in range(100):
    ticks = list(accumulate((rng.choice((95, 105)) for _ in range(80)), initial=10**14))
    starts, ends, admits, ready, sends = samples = ([], [], [], [], [])
    exact = []
    for _ in range(35):
        i, j, k = sorted(rng.choices(range(len(ticks)), k=3))
        a = ticks[i]-rng.randint(1, 500)
        b = ticks[j]+rng.randint(1, 500)
        z = min(b, ticks[k])
        exact.append((ticks[i]-a, ticks[j]-ticks[i], z-ticks[j], b-z, 0))
        for values, value in zip(samples, (a, b, i*100, j*100, k*100)):
            values.append(value)
    lo = eb.Bound(admits, starts, 5, 1)
    hi = eb.Bound(ready, ends, 5, -1)
    for (a, b, x, y, z), truth in zip(zip(*samples), exact):
        parts = eb.partition(a, b, x, y, z, lo.at, hi.at, 5)
        assert sum(parts) == sum(truth) == b-a
        assert all(0 <= p <= t for p, t in zip(parts[:-1], truth[:-1]))
        arrivals = sorted(rng.choices(range(a-5, b+5), k=12))
        args = arrivals, list(accumulate(arrivals, initial=0)), a-5, a, b
        lower = eb.charges(*args, parts)
        actual = eb.charges(*args, truth)
        assert all(0 <= p <= t for p, t in zip(lower[:-1], actual[:-1]))
        assert sum(lower) == sum(actual) == sum(max(0, b-max(d, a)) for d in arrivals if d > a-5)

assert eb.majority((500, 300, 100, 100, 0)) == "unknown"
assert eb.clusters([[1, 8, 2], [2, 1, 4], [3, 3, 5], [4, 6, 1]]) == [[1, 8], [8, 10]]
events = [[0, 1], [5_004_000_000, 5_004_001_000], [10_016_000_000, 10_016_001_000]]
assert eb.matches(events, 5008) == 1
assert eb.matches(events, 5000) == 0
a, b = eb.separation()
assert 9*5_012_000_000 < a < b < 10*5_004_000_000

data = list(map(json.loads, (eb.DIRECTORY/"exchange-bounds.jsonl").read_text().splitlines()))
items = list(eb.recordings())
assert len({r["trace_sha256"] for r in data}) == len(data) == 18
out = StringIO()
with redirect_stdout(out):
    eb.report(data)
    reject(eb.report, data[:-1])
assert "| Cached | 111 | 89 | 87 | 55 | 53 |" in out.getvalue()
assert "| Uncached | 12 | 469 | 4 | 5 | 27 | 3 |" in out.getvalue()
reject(eb.verify, data[1], items[0])
bad = deepcopy(data[0])
bad["bounds"]["5"]["behind"]["SET"]["work"] += 1
reject(eb.verify, bad, items[0])
bad = deepcopy(data[11])
bad["bounds"]["5"]["outside"].append(bad["bounds"]["5"]["outside"][0])
reject(eb.verify, bad, items[11])
bad = deepcopy(data[14])
p = bad["actual"]["cohorts"]["original"]["behind"]["GET"]
p["work"] += 1
p["before"] -= 1
reject(eb.verify, bad, items[14])
