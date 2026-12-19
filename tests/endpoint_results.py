# SPDX-License-Identifier: BUSL-1.1
"""Endpoint clocks, byte accounting, wait attribution and matched controls."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
import endpoint_report as endpoints
from cycle_report import validate


def reject(fn, *args):
    with redirect_stdout(StringIO()):
        try:
            fn(*args)
        except ValueError:
            return
    raise AssertionError("incorrect timing accepted")


# Server sees readability before the client write returns. The client
# gets plaintext before the server send returns. Neither overlap is a wait.
c = [1, 100, 182, 4, 15, 105, 135, 30, 1, 0, 25, 135, 140, 210, 26, 5, 3, 5, 195]
s = [1, 95, 120, 1, 130, 146, 16, 1, 0, 25, 146, 162, 208, 46, 1, 0, 5, 208]
q = [1, 0, 2, 0, 0, 150, 152, 153, 154, 155, 156, 160, 210, 0, 0, 0, 0, 0, 0]
assert len(c)*8 == endpoints.CLIENT.size and len(s)*8 == endpoints.SERVER.size
phases, detail = endpoints.partition(0, c, s, q, 100, 215, True)
assert phases == (5, 15, 0, 0, 10, 16, 4, 10, 2, 33, 0, 20)
assert detail == (30, 16, 46, 26, 4, 15, 50, 55)
assert sum(phases) == 115
# A write may also have returned before the next readiness poll began.
early = c.copy()
early[6], early[7], early[11] = 110, 5, 110
server = s.copy()
server[1] = 115
spans, _ = endpoints.partition(0, early, server, q, 100, 215, True)
assert spans[1:4] == (5, 5, 5) and sum(spans) == 115
reject(endpoints.partition, 0, c, s, q, 100, 215, False)
reject(endpoints.partition, 0, c, s, q, 110, 215, True)
for obj, changes in ((c, [(0, 2), (2, 211), (3, 0), (4, 116), (8, 0), (9, 1), (10, 26),
                          (13, 217), (14, 71), (17, 4), (18, 139)]),
                     (s, [(1, 121), (2, 104), (3, 7), (4, 117), (5, 151), (6, 15),
                          (10, 150), (11, 155), (12, 222), (16, 7)]),
                     (q, [(0, 2), (1, 1), (5, 131), (11, 167), (12, 190)])):
    for key, wrong in changes:
        obj[key], original = wrong, obj[key]
        reject(endpoints.partition, 0, c, s, q, 100, 215, True)
        obj[key] = original

# At 800/s per connection, a 4 ms SET holds up three subsequent
# reads. Charge only the part of each interval after their scheduled arrival.
group = endpoints.Cohort({20, 40, 60}, [(0, 1_000_000), (2_000_000, 3_000_000)])
# A local SET spends 1 ms preparing including an optional probe, then
# 0.5 ms each on data, first flush and descriptor. Use a zero-length last flush.
prior = [1, 0, 2, 0, 0, 1_500_000, 1_500_000, 2_500_000, 3_000_000, 3_500_000,
         4_000_000, 4_000_000, 4_000_000, 1_750_000, 2_000_000, 0, 0, 0, 0]
stages = [0]*len(endpoints.STAGES)
stages[endpoints.OWNER-1:endpoints.OWNER+1] = [1_500_000, 2_500_000]
group.observe(0, "SET", stages, 0, 4_000_000, 0, 0, prior)
zeros = (0,)*len(endpoints.STAGES)
instant = [1, 0, 1, 0, 0, 1, 1, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0]
for i in (20, 40, 60):
    group.observe(i, "GET", zeros, 4_000_000, 4_000_000, i*62500, 4_000_000, instant)
totals = group.result
assert totals["SET"]["parse"] == 250_000 and totals["SET"]["owner"] == 4_250_000
assert totals["blocked"] == 4_500_000 and totals["dominated"] == 3
assert totals["shared_ns"] == 1_500_000 and totals["shared_reads"] == 2
assert totals["inner"]["SET"]["prepare"] == 1_000_000
assert totals["inner"]["SET"]["descriptor"] == 1_250_000
assert sum(totals["inner"]["SET"].values()) == 4_250_000
assert endpoints.dominant(stages) == "owner"
assert endpoints.dominant([100, 100]) == "mixed"


def recordings():
    data = repo/"docs/results/docker-socket-endpoints.jsonl"
    items = list(map(json.loads, data.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        endpoints.report(items)
    assert table.getvalue().strip() in (repo/"docs/socket-endpoints.md").read_text()
    reject(endpoints.report, items[::-1])
    reject(endpoints.report, items[:-1])
    assert sum(i["row"]["checked"] for i in items) == 464000
    assert sum(i["row"]["LOAD"]["completed"] for i in items) == 7680000
    assert sum(i["row"]["SET"]["samples"] for i in items) == 1152000
    samples = [i["endpoints"] for i in items if "endpoints" in i]
    assert sum(e["original"]["count"] for e in samples) == 11749
    assert sum(e["original"]["dominated"] for e in samples) == 11625
    assert samples[1]["tail"]["shared_ns"] == 141612425599
    assert samples[1]["GET"]["peak"]["rtt"] == 71587042
    for item in items:
        reject(validate, item["row"])
        if "endpoints" not in item:
            reject(endpoints.verify_endpoints, dict(item, endpoints={}))
            continue
        reject(endpoints.verify_endpoints, {k: v for k, v in item.items() if k != "endpoints"})
        for field in ("observer_sha256", "client_sha256", "trace_sha256", "server_io_sha256", "client_io_sha256"):
            bad = deepcopy(item)
            bad["endpoints"][field] = "dead"
            reject(endpoints.verify_endpoints, bad)
        for group, field in (("counts", "samples"), ("counts", "slow_gap"), ("total", "owner"),
                             ("behind", "to_write"), ("large", "mixed"), ("peak", "rtt")):
            bad = deepcopy(item)
            bad["endpoints"]["GET"][group][field] += 1
            reject(endpoints.verify_endpoints, bad)
        for field in ("dispatch", "elapsed", "count"):
            bad = deepcopy(item)
            bad["endpoints"]["tail"][field] += 1
            reject(endpoints.verify_endpoints, bad)
        bad = deepcopy(item)
        bad["endpoints"]["tail"]["inner"]["GET"]["inbox"] += 1
        reject(endpoints.verify_endpoints, bad)
        bad = deepcopy(item)
        bad["endpoints"]["original"]["shared_ns"] = bad["endpoints"]["original"]["blocked"] + 1
        reject(endpoints.verify_endpoints, bad)
        bad = deepcopy(item)
        bad["endpoints"]["common"][0][1] = bad["endpoints"]["common"][0][0]
        reject(endpoints.verify_endpoints, bad)
        bad = deepcopy(item)
        bad["endpoints"]["original"]["GET"]["owner"] = -1
        reject(endpoints.verify_endpoints, bad)
        bad = deepcopy(item)
        bad["row"]["socket_trace"] = "tls" if bad["row"]["socket_trace"] == "poll" else "poll"
        reject(endpoints.verify_endpoints, bad)


recordings()
