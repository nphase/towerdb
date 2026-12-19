# SPDX-License-Identifier: BUSL-1.1
"""Sparse deadline evidence from the original PCIe capture and timing bounds."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import random
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import pcie_staging as p


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid evidence accepted")


assert p.crc32c(b"123456789") == 0xe3069283
assert p.difference(10, 10, 0) == -1_000_000
assert p.difference(7, 62, 5) == -58_947_369
assert p.difference(62, 7, 5) == 51_428_571
assert p.max_gap({1: 200, 4: 201, 5: 160}, 5) == (40, 43_157_895)
reject(p.precedence, [0, 20], [[20, 0]])
assert p.waiting({0: 4_000_000}) == {20: 2_750_000, 40: 1_500_000, 60: 250_000}
overlap = p.waiting({0: 11_000_000, 140: 11_250_000})
assert 140 not in overlap and overlap[160] == 1_250_000 and 180 not in overlap
assert not p.waiting({0: 1_250_000})
assert not p.waiting({p.END-20: p.END*p.NS+1})
assert p.concurrent({1: p.NS, 2: p.NS}, 0) == (1, p.NS, (0, 1), 0)
assert p.concurrent({1: p.NS, 2: p.NS}, p.NS) == (0, 0, (0, 0), 0)
assert p.concurrent({1: p.NS+1, 2: p.NS}, 0) == (2, 2*p.NS, (1, 1), 0)
reject(p.concurrent, {0: p.NS}, 0)
reject(p.concurrent, {1: p.NS}, -1)
one_per_lane = [next(i for i in range(lane, 60, 20) if not p.is_set(i)) for lane in range(20)]
together = {i: (100-i)*p.NS for i in one_per_lane}
start = max(together)*p.NS+100
assert p.concurrent(together, 100) == (20, start, (10, 10), 100*p.NS-start)

# Simulate distinct offsets, changing rates at the limits of the allowance,
# truncation, overtaking and a scheduled burst. A lower bound may never
# charge more than the true time before that earlier stage.
rng = random.Random(101)
slots = [i for i in range(16000) if p.is_set(i)]
actual = {}
thread = [0]*20
for i in slots:
    cost = rng.randrange(1, 2_000_000) + (53_000_000 if 4999 < i < 5020 else 0)
    actual[i] = max(i*p.NS, thread[i%20])+cost
    thread[i%20] = actual[i]+1000
sequences = [[] for _ in range(4)]
for i in sorted(slots, key=actual.get):
    sequences[rng.randrange(4)].append(i)
edges = p.precedence(slots, sequences)
# Give the client, the inbox and each owner's FIFO separate timelines.
# A later request can enter while the previous SET is still queued.
sent_at, entry_at = {}, {}
last_reply = [0]*20
for i in slots:
    sent_at[i] = rng.randint(max(i*p.NS, last_reply[i%20]), actual[i])
    last_reply[i%20] = actual[i]+1000
for seq in sequences:
    prior = 0
    for i in seq:
        entry_at[i] = prior = rng.randint(max(sent_at[i], prior), actual[i])
assert any(entry_at[j] < actual[i] for seq in sequences for i, j in zip(seq, seq[1:]))

# No timestamp tie can prove overtaking. A strict order proves prior
# entry, not that the earlier SET had staged at that moment.
test_stages = {0: 12_000_000, 7: 11_000_000}
assert p.before_owner(test_stages, [[7, 0]], {0: 9, 7: 9})[1][0] == 0
assert p.before_owner(test_stages, [[0, 7]], {0: 9, 7: 8})[1][0] == 7*p.NS
assert p.before_owner(test_stages, [[7, 0]])[1][0] == 7*p.NS
assert p.before_owner(test_stages, [[7], [0]], {0: 9, 7: 8})[1][0] == 0
observed = p.waiting(actual)
for error in (0, 1, 5):
    wall, previous = rng.randrange(10**16, 10**17), 0
    markers = {}
    for i in sorted(slots, key=actual.get):
        wall += (actual[i]-previous)*(100+rng.choice((-error, error)))
        previous = actual[i]
        if p.expires(i+1):
            markers[i] = wall//100_000_000
    for use in (None, error):
        plain = p.earliest(slots, markers, use)
        ordered = p.earliest(slots, markers, use, edges)
        # Include markers alone, physical order alone, and their combination.
        for estimates, stamps in ((plain, markers), (ordered, None),
                                  (p.earliest(slots, {}, use, edges), None)):
            sent, entry = p.before_owner(estimates, sequences, stamps)
            assert all(i*p.NS <= sent[i] <= sent_at[i] and sent[i] <= entry[i] <= entry_at[i]
                       for i in slots)
            for predicted, measured in ((sent, sent_at), (entry, entry_at)):
                truth = p.waiting(measured)
                assert all(n <= truth[s] for s, n in p.waiting(predicted).items())
        assert all(i*p.NS <= plain[i] <= ordered[i] <= actual[i] for i in slots)
        assert all(n <= observed[slot] for slot, n in p.waiting(ordered).items())
        for age in (250_000, 20_000_000, 47_185_920):
            peak, at, workers, longest = p.concurrent(p.waiting(ordered), age)
            active = [s for s, length in observed.items() if age <= at-s*p.NS < length]
            assert peak <= len(active)
            for w in range(2):
                assert workers[w] <= len({s % 20 for s in active if s % 2 == w})
            assert longest <= p.concurrent(observed, age)[3]


row = json.loads(p.SOURCE.read_text())
data = json.loads((repo/"docs/results/gce-pcie-staging.json").read_text())
assert len(data["records"]) == 5894
assert sum(bool(r[2]) for r in data["records"]) == 1394
with redirect_stdout(StringIO()) as table:
    p.report(row, data)
doc = (repo/"docs/ssd-staging.md").read_text()
staging, entry = table.getvalue().strip().split("\n\n| Evidence | Earlier SET milestone")
assert staging in doc and "| Evidence | Earlier SET milestone"+entry in doc
assert "60.053 | 4 | 1,074 | 23 | 18.974" in table.getvalue()
assert "62.220 | 22 | 4,112 | 58 | 79.199" in table.getvalue()
assert "157 | 57.752000000 | 5 | 3 |" in table.getvalue()
assert "498 | 57.752062500 | 10 | 10 | 16.792" in table.getvalue()
assert "921,042 | 921,124 | 57.565125000 | 57.639260483" in table.getvalue()
assert "57.639260483 to 58.997312500" in table.getvalue()
assert "Expiry only, 5% | Client dispatch | 51.3026 | 2 | 762 | 5 | 11.422" in table.getvalue()
assert "Append order, no timestamps | Owner entry | 48.4375 | 3 | 3,244 | 2" in table.getvalue()
assert "Append order, 5% | Owner entry | 53.4704 | 8 | 3,839 | 16 | 65.176" in table.getvalue()

# Verify the two prior-reply witnesses with no use of physical order.
marks = {i: d-100 for i, _, d, _ in data["records"] if d and p.BEGIN <= i < p.END}
for a, b, ref, delay in ((923207, 923347, 925448, 50259868), (927379, 927519, 929283, 51302631)):
    assert all(p.is_set(i) for i in (a, b, ref))
    assert a < b and a%20 == b%20 and all(not p.is_set(i) for i in range(a+20, b, 20))
    assert (ref-b)*p.NS+p.difference(marks[a], marks[ref], 5) == delay
assert marks[927379]-marks[928014] == 13 and p.record_owner(927379) == p.record_owner(928014)
assert (928014-927379)*p.NS == 39687500
slots = [i for i in range(p.BEGIN, p.END) if p.is_set(i)]
sent, _ = p.before_owner(p.earliest(slots, marks, 5), [], marks)
assert sorted(s for s, w in p.waiting(sent).items() if w >= 47185920) == [
    923367, 923387, 927539, 927559, 927579]
# An increasing suffix on each owner must overlap, including when an
# address appears on the low side of a wrap.
placement = dict(records=[[0, 100], [7, 2], [400, 6], [14, 50], [414, 52]])
assert p.placement_interval({"windows": [{"max_ns": 10}]}, placement, [[0, 7, 400], [14, 414]]) == (
    [(0, 0, 7, 0, 27*p.NS+10)], 34*p.NS+10, 400*p.NS)
reject(p.placement_interval, row, placement, [[0, 400, 7]])
reject(p.placement_interval, {"windows": [{"max_ns": 30_000_000}]}, placement, [[7, 400]])
reject(p.validate, dict(row, plan=dict(row["plan"], poll_workers=1)), data)
reject(p.validate, dict(row, plan=dict(row["plan"], key_lanes=20)), data)
for index in range(4):
    bad = deepcopy(data)
    bad["records"][0][index] += 1 if index != 1 else p.SLICE
    reject(p.validate, row, bad)
bad = deepcopy(data)
bad["heads"][0][0] += 1
reject(p.validate, row, bad)
reject(p.validate, row, dict(data, region_sha256="wrong"))
reject(p.validate, row, dict(data, records=data["records"][:-1]))
bad = deepcopy(data)
del bad["records"][next(i for i, record in enumerate(bad["records"]) if not record[2])]
reject(p.validate, row, bad)
