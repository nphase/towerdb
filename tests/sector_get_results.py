# SPDX-License-Identifier: BUSL-1.1
"""Guard the sector read comparisons, client queue bounds and cold verification."""
from copy import deepcopy
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo/"ci"))
from sector_get_report import burst, cycle_rows, cycle_table, load, order, table, validate, validate_cycle


def reject(row, check=validate):
    try:
        check(row)
    except ValueError:
        return
    raise AssertionError("inconsistent sector evidence accepted")


data = repo/"docs/results"
doc = (repo/"docs/sector-gets.md").read_text()
sockets = list(map(json.loads, (data/"docker-sector-sockets.jsonl").read_text().splitlines()))
assert len(sockets) == 8
for i, row in enumerate(sockets):
    runtime, other = ("native", "seastar") if i % 2 == 0 else ("seastar", "native")
    sharing = i//2 in (1, 2)
    sent = 2 if sharing else 9
    assert row == dict(runtime=runtime, enabled=sharing, followers=7*sharing, pages=3*sent+3,
                       verified=1, old_replies=6, new_replies=1, detached=2, reopened=other,
                       trimmed=sent, bytes_read=sent*8704+12288, packed_write=4*4096,
                       cold_bytes=2*8704+4096, packed=1)
rows = load(data/"docker-sector-gets.jsonl", order)
assert len(rows) == 24 and sum(r["checked"] for r in rows) == 49152
assert sum(r["LOAD"]["completed"] for r in rows) == 1536000
assert sum(validate(r) for r in rows) == 1950341120
assert "\n".join(table(rows)) in doc
assert [burst(r) for r in rows if r["GET"]["p99_ns"] >= 47_000_000] == [
    (4, 173801472, 544, 392), (3, 50200576, 544, 361)]
for a, b in zip(rows[::2], rows[1::2]):
    enabled, base = (a, b) if a["info"]["sector_gets"] else (b, a)
    assert enabled["device"]["num_read_ops"] == base["device"]["num_read_ops"]
    assert base["device"]["bytes_read"] - enabled["device"]["bytes_read"] == validate(enabled)
    assert (enabled["GET"]["p99_ns"] < base["GET"]["p99_ns"]) == a["case"].startswith("sectors512")
for section, field in (("device", "num_read_ops"), ("device", "bytes_read"), ("device", "bytes_written"),
                       ("pages", "pages_read"), ("info", "sector_gets"), ("info", "share_gets"),
                       ("info", "cache_mib"), ("GET", "samples")):
    bad = deepcopy(rows[1])
    bad[section][field] += 1
    reject(bad)
for field in ("get_sector_bytes", "trimmed_gets", "get_bytes_saved"):
    for i in (1, 20):
        bad = deepcopy(rows[i])
        bad["info"]["owners"][0][field] += 1
        reject(bad)
for field in ("checked", "reopened", "markers"):
    bad = deepcopy(rows[1])
    bad[field] -= 1
    reject(bad)

cycles = cycle_rows(data/"docker-sector-cycle.jsonl")
assert len(cycles) == 4 and sum(r["checked"] for r in cycles) == 31280
assert sum(r["LOAD"]["completed"] for r in cycles) == 3840000
assert sum(r["SET"]["samples"] for r in cycles) == 576000
assert len({r["digest"] for r in cycles}) == 1
assert "\n".join(cycle_table(cycles)) in doc
for field in ("reopened_sector_gets", "checked"):
    bad = deepcopy(cycles[1])
    bad[field] += 1
    reject(bad, validate_cycle)
for field in ("get_sector_bytes", "trimmed_gets", "get_bytes_saved"):
    bad = deepcopy(cycles[1])
    bad["info"]["owners"][0][field] = 0
    reject(bad, validate_cycle)
bad = deepcopy(cycles[1])
bad["digest"] = cycles[1]["digest"][::-1]
reject(bad, validate_cycle)
