# SPDX-License-Identifier: BUSL-1.1
"""Reject wrong owner decisions, stale recovery images and altered timing totals."""
from collections import Counter
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import expiry_decisions as trace
import expiry_stopped as stopped
from set_waits import wait_report, verify_waits


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("altered expiry evidence accepted")


# Reconstruct the two original schedule positions with a wall adjustment.
# First sample is a SET after a read probe, second a planned GET.
put, get = trace.WATCH
a = [5, put//20, 2, 3, 3, 10, 11, 80, 81, 82, 83, 84, 85, 15, 60, 0, 0, 0, 0,
     62, 65, 1000, 1100, 1, 1]
b = [5, get//20, 1, 3, 3, 91, 92, 95, 98, 0, 0, 99, 100, 0, 0, 0, 0, 0, 0,
     93, 94, 1100, 1100, 3, 1]
assert len(trace.ROW.pack(*a)) == 200
r = trace.pair(put, get, (a, b))
assert r["kind"] == "planned_expired" and r["checked_header"] and not r["past_deadline_ms"]
for row, index, wrong in ((a, 19, 57), (a, 22, 1099), (b, 19, 90), (b, 20, 96),
                          (b, 21, 1099), (b, 23, 2), (b, 24, 0), (b, 4, 1), (b, 0, 15),
                          (b, 22, 1098), (a, 23, 0)):
    orig, row[index] = row[index], wrong
    reject(trace.pair, put, get, (a, b))
    row[index] = orig
reject(trace.pair, put, get+1, (a, b))
reject(trace.lookup, bytes(200), put, get)
b[21], b[23] = 1099, 2
assert trace.pair(put, get, (a, b))["kind"] == "planned_hit"

# A possibly unconfirmed overwrite does not excuse a stale third version.
expected = [(0, 0), (22, 150), (242, 0)]
observed = {0: (0, 0), 2: (242, 0)}
result = stopped.compare(expected, {2: 305}, observed, 150)
assert result["ambiguous"] == [[2, 242, 305, "previous"]]
assert result["counts"]["absent"] == 1
changed = {0: (0, 0), 2: (305, 0)}
assert stopped.compare(expected, {2: 305}, changed, 150)["ambiguous"][-1][-1] == "new"
reject(stopped.compare, expected, {}, changed, 150)
reject(stopped.compare, expected, {2: 305}, {0: (0, 0), 2: (210, 0)}, 150)
reject(stopped.compare, expected, {2: 305}, {0: (0, 0)}, 150)
reject(stopped.compare, expected, {}, observed, 149)
reject(stopped.compare, expected, {}, {**observed, 1: (22, 152)}, 150)
reject(stopped.next_writes, [200]*19)
reject(stopped.next_writes, [0]*20)

# Adjacent observations are intervals. A slow clock read widens the
# possible overlap and must never increase the guaranteed offset change.
assert trace.largest_step([(100, 1000, 105), (200, 1120, 209)]) == (11, 100, 209)
assert trace.largest_step([(100, 1000, 105), (200, 1120, 220)]) == (0, 100, 220)

folder = repo/"docs/results"
rows = list(map(json.loads, (folder/"docker-expiry-decisions.jsonl").read_text().splitlines()))
grouped = list(map(json.loads, (folder/"docker-expiry-groups.jsonl").read_text().splitlines()))
live = list(map(json.loads, (folder/"docker-expiry-origins.jsonl").read_text().splitlines()))
cuts = list(map(json.loads, (folder/"docker-expiry-stopped.jsonl").read_text().splitlines()))
doc = (repo/"docs/expiry-decisions.md").read_text()
for data in (rows, grouped, live):
    for report in (trace.report, wait_report, trace.queue_report):
        buf = StringIO()
        with redirect_stdout(buf):
            if report is trace.report:
                report(data, data is not rows)
            else:
                report(data)
        assert buf.getvalue().strip() in doc
buf = StringIO()
with redirect_stdout(buf):
    stopped.report(cuts)
assert buf.getvalue().strip() in doc

all_rows = rows+grouped+live
for key in ("expiry.bin", "client", "clocks"):
    assert len({r["sha256"][key] for r in all_rows}) == 12
for key in ("towerd_expiry", "latency_scratch"):
    assert len({r["sha256"][key] for r in all_rows}) == 1
assert len({r["queues"]["live_sha256"] for r in live}) == 4
assert all("live_sha256" not in r["queues"] for r in rows+grouped)
for data in (grouped, live):
    assert [r["info"]["group_probes"] for r in data] == [0, 1, 1, 0]
assert [sum(o.get("group_probe_joins", 0) for o in r["info"]["owners"]) for r in grouped] == [0, 2326, 240, 0]
assert grouped[0]["decisions"]["step"] == dict(forward_ns=3739444, interval_ns=5676917,
                                               possible=2646, crossed=2622, min_age_ns=104305000)

totals = Counter()
for row in rows:
    totals.update(row["decisions"]["counts"])
assert totals == dict(writes=36000, reads=190652, misses=184488, planned_hit=6164,
                      planned_expired=196, inline_miss=184292, at_deadline=11, last_live_ms=56,
                      uncertain=64, uncertain_nil=40)
assert [r["decisions"]["earlier"]["wall_ms"] for r in rows] == [96, 97, 96, 97]
for row in grouped:
    totals.update(row["decisions"]["counts"])
assert totals == dict(writes=72000, reads=381304, misses=369084, planned_hit=12220,
                      planned_expired=324, inline_miss=368760, at_deadline=17, last_live_ms=126,
                      uncertain=87, uncertain_nil=52)
for row in live:
    totals.update(row["decisions"]["counts"])
assert totals == dict(writes=108000, reads=571956, misses=553709, planned_hit=18247,
                      planned_expired=410, inline_miss=553299, at_deadline=19, last_live_ms=203,
                      uncertain=98, uncertain_nil=60)
assert all(r["queues"]["peak"][2][0] < r["queues"]["peak"][3][0] for r in all_rows)
assert sum(len(r["set_waits"]["pending"]) for r in all_rows) == 60
assert sum(bool(r["set_waits"]["pending"]) for r in all_rows) == 6
assert grouped[1]["set_waits"]["pending"][5] == dict(distance=20, k=2, close=7824, pending=7824)
assert live[0]["queues"]["peak"][1] > 160000000
assert all(r["decisions"][k]["kind"] == "planned_hit" for k in ("earlier", "watched") for r in all_rows)
assert all(w["late"]*100 > w["gets"] for r in all_rows for w in r["windows"])
assert sum(sum(c["lengths"]) for c in cuts) == 1084813 and sum(c["writes"] for c in cuts) == 162722
assert sum(c["counts"]["matched"] for c in cuts) == 14703
assert sum(c["counts"]["absent"] for c in cuts) == 932
assert Counter(item[3] for c in cuts for item in c["ambiguous"]) == {"absent": 1, "previous": 4}

bad = deepcopy(grouped[1])
bad["set_waits"]["pending"][5]["close"] = 5469
reject(verify_waits, bad)
bad = deepcopy(grouped[1])
bad["set_waits"]["pending"][5]["pending"] = 7823
reject(verify_waits, bad)
bad = deepcopy(grouped[0])
bad["decisions"]["step"]["possible"] = 0
reject(trace.verify, bad)
bad = deepcopy(live[0])
bad["queues"]["server"] = grouped[0]["sha256"]["expiry.bin"]
reject(trace.verify, bad)
bad = deepcopy(rows[0])
bad["decisions"]["uncertain"][0][2] = -3
reject(trace.verify, bad)
bad = deepcopy(rows[0])
bad["decisions"]["counts"]["planned_expired"] += 1
reject(trace.verify, bad)
bad = deepcopy(rows[0])
bad["set_waits"]["positions"][0]["before_send"] = 0
reject(verify_waits, bad)
bad = deepcopy(rows[0])
bad["set_waits"]["tail"]["before_ack"] = 0
reject(verify_waits, bad)
bad = deepcopy(cuts[0])
bad["ambiguous"].pop()
reject(stopped.verify, bad)
bad = deepcopy(cuts[0])
bad["counts"]["matched"] -= 1
reject(stopped.verify, bad)
print("Verified timed SET and GET decisions, queue bounds and both interrupted recoveries")
