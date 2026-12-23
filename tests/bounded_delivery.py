# SPDX-License-Identifier: BUSL-1.1
"""Check deadline bounds against clocks with known offset and variable rate."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
from random import Random
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from get_bounds import Clocks, PARTS, RATE, TARGET, later_bound, portions, read, report, summarize, verify


def reject(function, *args):
    try:
        function(*args)
    except ValueError:
        return
    raise AssertionError("invalid bound accepted")


# Two constraints pin the offset even though the measured exchange has
# slack on both sides. The server send may end after the client finishes.
samples = ([100, 100], [100+TARGET, 100+3*TARGET], [300, 300+TARGET],
           [300+TARGET, 300+2*TARGET], [300+TARGET, 400+3*TARGET])
assert portions(Clocks(samples, 0), 100, 100+3*TARGET, 300+TARGET, 300+2*TARGET) == (
    TARGET, TARGET, TARGET, 2*TARGET, 3*TARGET)
for missed in (0, 1, 2, 100):
    vals = [TARGET]*missed + [TARGET-1]*(100-missed)
    g = summarize(0, [vals]*len(PARTS))
    assert g["rtt"]["late"] == missed and g["rtt"]["p99"] == TARGET-(missed < 2)
reject(summarize, 0, [[]]*len(PARTS))
reject(portions, Clocks(samples, 0), 101, 100+TARGET, 300, 300+TARGET)

rng = Random(58000)
for _ in range(40):
    # Map successive 20 ns of server time to 19, 20 or 21 client ns.
    actual = [rng.randrange(-5000, 5000)]
    for i in range(200):
        actual.append(actual[-1]+rng.randrange(19, 22))
    exchanges = []
    for j in range(100):
        i = rng.randrange(195)
        k = rng.randrange(i, 201)
        a, b = actual[i]-rng.randrange(51), actual[k]+rng.randrange(1, 81)
        exchanges.append((a, b, 20*i, 20*k, 20*k+500))
    clock = Clocks(list(zip(*exchanges)), RATE)
    for a, b, x, y, _ in exchanges:
        before, work, after, outside, rtt = portions(clock, a, b, x, y)
        left, right = actual[x//20], actual[y//20]
        assert before <= left-a and work <= right-left and after <= b-right
        assert before+after <= outside <= rtt-(right-left) and rtt == b-a
        assert outside == later_bound(clock, before, b, x, y, rtt)
        for j in (y//20, (y//20+200)//2, 200):
            rest = later_bound(clock, before, b, x, j*20, rtt)
            assert before <= rest <= min(outside, left-a+max(0, b-actual[j]))


article = (root/"docs/get-bounds.md").read_text()
for base in ("gce-reclaim-probes", "gce-source"):
    items = read(root/f"docs/results/{base}.jsonl")
    records = read(root/f"docs/results/{base}-bounds.jsonl")
    with redirect_stdout(StringIO()) as out:
        report(items, records)
    assert out.getvalue().strip() in article
    reject(report, items, records[::-1])
    reject(report, items, records[:-1])
    for field, val in (("rate", 0), ("client_sha256", "abc"), ("trace_sha256", "abc")):
        reject(verify, items[0], dict(records[0], **{field: val}))
    for key in PARTS:
        for field, value in (("ns", 0), ("p99", -1), ("late", 816001)):
            changed = deepcopy(records[0])
            changed["groups"][-1][key][field] = value
            reject(verify, items[0], changed)
    for path in ("ready", "received", "sent"):
        changed = deepcopy(records[0])
        changed["routes"][0][path]["late"] = 816001
        reject(verify, items[0], changed)
    for field in ("count", "histogram", "size"):
        changed = deepcopy(records[0])
        changed["groups"][0][field] += 1
        reject(verify, items[0], changed)
