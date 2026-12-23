# SPDX-License-Identifier: BUSL-1.1
"""Check per-owner arithmetic against a separate forward enumeration of the SETs."""
import json
import math
from pathlib import Path
import subprocess
import sys

from reactor_group import key_hash
root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"tools"))
from capacity_plan import LIMIT, MASK, match_counts
from churn_plan import project, validate
from live_schedule import Versions, turnover, writes

binary = sys.argv[1]


def routes(first, count):
    bins = [0] * 65536
    hashes = 0
    for i in range(first, first + count):
        h = key_hash(i.to_bytes(8, "little"))
        bins[h >> 48] += 1
        hashes += h
    return json.dumps(dict(first=first, count=count, workers=1, bins=bins,
                           id_sum=sum(range(first, first + count)) & MASK, hash_sum=hashes & MASK))


def replay(first, count, workers, owners, start, end):
    args = [first, count, workers, owners, start, end]
    return json.loads(subprocess.check_output([binary, *map(str, args)]))


def ordinal(lane, rounds):
    return rounds // 20 * 3 + sum((r + lane) % 20 in {0, 7, 14} for r in range(rounds % 20))


def forward(first, count, owners, start, end):
    width = count // 20
    step = 1000003
    while math.gcd(step, width) > 1:
        step += 1
    visits = [ordinal(lane, start) for lane in range(20)]
    delta = [dict(sets=0, changed=0, expired_delta=0) for _ in range(owners)]
    for r in range(start, end):
        for lane in range(20):
            if (r + lane) % 20 not in (0, 7, 14):
                continue
            n = visits[lane]
            visits[lane] += 1
            position = (31337 * lane + step * n) % width
            key = (first + position * 20 + lane).to_bytes(8, "little")
            row = delta[(key_hash(key) >> 48) % owners]
            row["sets"] += 1
            row["expired_delta"] += r % 16 == 0
            if n < width:
                row["changed"] += 1
            else:
                # Count backwards by whole 20-round periods, then locate
                # the previous visit by stepping back at most twice.
                prior = r - width // 3 * 20
                for _ in range(width % 3):
                    prior -= 1
                    while (prior + lane) % 20 not in (0, 7, 14):
                        prior -= 1
                row["expired_delta"] -= prior % 16 == 0
    return delta


last = 10_000_000 * 604800 // 20
for size, owners, start, end in ((20, 1, 0, 1), (40, 4, 0, 2500), (420, 7, 199, 212),
                                 (80, 3, 0, 431), (1620, 64, 901, 6400),
                                 (20*1000003, 24, 0, 110), (LIMIT, 63, last-121, last)):
    first = LIMIT - size
    expected = forward(first, size, owners, start, end)
    for workers in (1, 7):
        assert replay(first, size, workers, owners, start, end) == expected
assert any(d["expired_delta"] < 0 for d in forward(0, 20, 1, 1, 16))

# Each lane can have finished a different number of requests at the
# deadline. Include a lane with none, complete lanes and repeated visits.
size = 420
end = 1031
schedule = Versions(size, end * 20)
completed = [min(end, i * 67) for i in range(20)]
prefix = [writes(i, n) for i, n in enumerate(completed)]
expected = [0] * size
for lane, n in enumerate(completed):
    j = 31337 * lane
    for r in range(n):
        if (r + lane) % 20 in (0, 7, 14):
            expected[j % (size // 20) * 20 + lane] += 1
            j += 1000003
assert [schedule.history(i, prefix)[2] for i in range(size)] == expected

for args in ((0, 0, 1, 1, 0, 1), (0, 21, 1, 1, 0, 1), (LIMIT-19, 20, 1, 1, 0, 1),
             (0, 20, 0, 1, 0, 1), (0, 20, 129, 1, 0, 1), (0, 20, 1, 65, 0, 1),
             (0, 20, 1, 0, 0, 1), (0, 20, 1, 1, 2, 2), (0, 20, 1, 1, 0, last+1)):
    result = subprocess.run([binary, *map(str, args)], capture_output=True)
    assert result.returncode == 2 and not result.stdout

# Compare the minimum and its predecessor to full independent sweeps,
# including final TTL state after repeatedly extending the prefix.
size = 16000
first = LIMIT - size
data = routes(first, size)
for ttl in (0, 100):
    plan = project(data, 4, 60, ttl, binary, 3, pages=16516)
    assert plan["minimum_rate"] > plan["aggregate_rate_floor"]
    assert plan["preceding"]["rate"] + 20 == plan["minimum_rate"]
    for name in ("preceding", "schedule"):
        row = plan[name]
        rate = row["rate"]
        assert row == project(data, 4, 60, ttl, binary, 1, pages=16516, rate=rate)["schedule"]
        assert (min(row["sets"]) >= 5505) == row["covers_all_if_accepted"] == (name == "schedule")
        expected = forward(first, size, 4, 0, rate * 3)
        assert row["sets"] == [d["sets"] for d in expected]
        assert row["expired"] == [d["expired_delta"] if ttl else 0 for d in expected]
        versions = Versions(size, rate * 60)
        sets, expired = [0]*4, [0]*4
        for i in range(size):
            owner = (key_hash((first+i).to_bytes(8, "little")) >> 48) % 4
            v, n, within = versions.history(i, versions.counts)
            assert within == n
            sets[owner] += n
            expired[owner] += bool(ttl and v and (v-1)//20 % 16 == 0)
        assert sets == row["sets"] and expired == row["expired"]

# All writes to one owner, or no possible rate in the client envelope.
one = project(data, 1, 60, 1, binary, 2)
assert one["minimum_rate"] == one["aggregate_rate_floor"]
for population, owners in ((routes(0, 20), 64), ((root/"docs/results/routes-100b.json").read_bytes(), 4)):
    try:
        project(population, owners, 1, 1, binary, 1)
    except ValueError as e:
        assert "empty owner" in str(e) or "exceeds client rate" in str(e)
    else:
        raise AssertionError("impossible turnover accepted")

# Same aggregate count, different owner. A global DBSIZE check alone would accept it.
for prefix in ("worker", "reactor"):
    info = dict(shards=2, reactor=int(prefix == "reactor"), keys=7,
                **{prefix+"_0_keys": 3, prefix+"_1_keys": 4})
    assert match_counts([3, 4], info) == [3, 4]
    try:
        match_counts([4, 3], info)
    except ValueError as e:
        assert "distribution" in str(e)
    else:
        raise AssertionError("owner mismatch accepted")


# Check the published 72-hour counts without repeating the 100B scan
# in CI. Replay the extra rounds between rates, including every expiry
# transition. Four owners combine the same high hash bits modulo four.
saved = json.loads((root/"docs/results/turnover-100b.json").read_text())
data = (root/"docs/results/routes-100b.json").read_bytes()
for n in (4, 64):
    pair = saved[str(n)]
    soak, minimum = pair["soak"], pair["minimum"]
    assert soak["schedule"]["rate"] == 16000 and not soak["schedule"]["covers_all_if_accepted"]
    assert minimum["schedule"]["rate"] == minimum["minimum_rate"]
    assert minimum["schedule"]["covers_all_if_accepted"]
    for plan in (soak, minimum):
        assert plan["first"] == 0 and plan["count"] == LIMIT and plan["owners"] == n
        assert plan["seconds"] == 259200 and plan["ttl_ms"] == 100 and plan["ring_start_pct"] == 75
        for name in ("schedule", "preceding", "at_floor"):
            if name not in plan:
                continue
            row = plan[name]
            sizing = turnover(LIMIT, row["rate"], 259200, data, n)
            assert plan["aggregate_rate_floor"] == sizing["rate_floor"]
            assert plan["pages_per_owner"] == sizing["pages_per_owner"]
            assert plan["sets_required_per_owner"] == sizing["sets_required_per_owner"]
            assert row["keys"] == sizing["keys_per_owner"]
            validate(row, Versions(LIMIT, row["rate"] * 259200).coverage(100))
            assert row["covers_all_if_accepted"] == (min(row["sets"]) >= plan["sets_required_per_owner"])

four = saved["4"]["minimum"]
assert four["minimum_rate"] == four["aggregate_rate_floor"]
many = saved["64"]["minimum"]
assert many["preceding"]["rate"] + 20 == many["minimum_rate"]
assert not many["preceding"]["covers_all_if_accepted"]
assert many["at_floor"]["rate"] == many["aggregate_rate_floor"]
prior = four["schedule"]
for name in ("at_floor", "preceding", "schedule"):
    row = many[name]
    diff = replay(0, LIMIT, 3, 64, prior["rate"] * 12960, row["rate"] * 12960)
    for k, field in (("sets", "sets"), ("expired", "expired_delta"), ("changed", "changed")):
        original = [v-d[field] for v, d in zip(row[k], diff)]
        n = len(prior[k])
        assert [sum(original[i::n]) for i in range(n)] == prior[k]
    prior = row
