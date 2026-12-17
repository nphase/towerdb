# SPDX-License-Identifier: BUSL-1.1
"""Reconcile both policies and verify that the published tables match the raw results."""
from contextlib import redirect_stdout
from copy import deepcopy
from functools import partial
from io import StringIO
import json
from pathlib import Path
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from prefix_report import mixed, burst, PAGES, WIDTH, MID, PACK, PACK_ARMS
from independent_report import report, MIDDLE


def replay(name, report, doc="prefix"):
    source = repo / f"docs/results/docker-{name}.jsonl"
    rows = list(map(json.loads, source.read_text().splitlines()))
    with redirect_stdout(StringIO()) as table:
        report(rows)
    assert table.getvalue().strip() in (repo / f"docs/{doc}.md").read_text()
    return rows


def reject(report, rows, path, value):
    data = deepcopy(rows)
    node = data
    for field in path[:-1]:
        node = node[field]
    node[path[-1]] = value
    with redirect_stdout(StringIO()):
        try:
            report(data)
        except ValueError:
            return
    raise AssertionError(f"corrupt result accepted at {path}")


pack_report = partial(report, arms=PACK_ARMS)
pack_burst = partial(burst, order=PACK)
packed = replay("packed", pack_report, "packing")
packed_bursts = replay("packed-burst", pack_burst, "packing")
for r in packed:
    m = r["info"]
    assert m["ring_packed_pages_saved"] == (567 if m["pack_reclaim"] else 0)
    assert r["GET"]["p99_ns"] < 250000 and r["LOAD"]["in_window"] == 192000
    assert not m["storage_refusals"]
for i in (0, 3, 4, 7):
    paired = [r["info"] for r in packed[i // 4 * 4 + 1:i // 4 * 4 + 3]]
    assert all(2 * m["pages_written"] < packed[i]["info"]["pages_written"] for m in paired)
assert all(not r["refused"] for r in packed_bursts)
reject(pack_report, packed, (1, "info", "ring_packed_pages_saved"), 0)
reject(pack_report, packed, (2, "info", "ring_scanned_extents"), 0)
reject(pack_report, packed, (5, "info", "pack_reclaim"), 0)
reject(pack_report, packed, (6, "recovered_extents"), 1148)
reject(pack_burst, packed_bursts, (1, "info", "ring_packed_pages_saved"), 568)
reject(pack_burst, packed_bursts, (3, "info", "pack_reclaim"), 1)


mid = replay("prefix-middle", partial(burst, order=MID), "independent")
for r in mid:
    assert len(r["refused"]) == (0 if r["info"]["scale_reclaim"] else 12)
reads = replay("independent", report, "independent")
middle = replay("independent-middle", partial(report, arms=MIDDLE), "independent")
for r in reads + middle:
    assert [r["GET_" + str(w)]["samples"] for w in (1024, 4096, 8192)] == [54085, 54468, 54647]
for path, value in (
        ((0, "plan", "write_keys"), 15),
        ((0, "info", "ring_start_pct"), 93),
        ((1, "DISPATCH", "after_set"), 1),
        ((1, "VERSIONS", "k0"), 0),
        ((0, "REFUSED_SLOTS"), {"s1": 1, "s1507": 1, "s1514": 1, "s1520": 1}),
        ((2, "GET_1024_SUM", "rtt_ns"), 0),
        ((3, "GET_4096", "samples"), 0),
        ((4, "GET_8192", "p999_ns"), 0),
        ((5, "windows", 0, "gets"), 0),
        ((6, "info", "ring_relocated_pages"), 0),
        ((7, "info", "async_gets"), 0),
        ((8, "seastar"), 0),
        ((9, "checked"), 1715)):
    reject(report, reads, path, value)


width_report = partial(burst, order=WIDTH)
width = replay("prefix-width", width_report)
pages = replay("prefix-pages", partial(burst, order=PAGES))
for r in pages:
    assert len(r["refused"]) == (6 if r["info"]["scale_reclaim"] else 12)
for r in width:
    m = r["info"]
    expected = (0 if m["ring_start_pct"] == 90 else 2) if m["scale_reclaim"] else 12
    assert len(r["refused"]) == m["ring_limit_hits"] == expected
reject(width_report, width, (0, "initial_extents"), 1149)
reject(width_report, width, (1, "initial_pages"), 3446)
reject(width_report, width, (2, "recovered_extents"), 1700)
reject(width_report, width, (3, "info", "ring_start_pct"), 94)
reject(width_report, width, (4, "info", "logical_bytes"), 0)
reject(width_report, width, (5, "info", "ring_relocated_pages"), 0)
reject(width_report, width, (6, "latest", 1), 0)

again = (repo / "docs/results/docker-prefix-recheck.jsonl").read_text().splitlines()
recheck = list(map(json.loads, again))
with redirect_stdout(StringIO()):
    burst(recheck)
assert all(len(r["refused"]) == (0 if r["info"]["scale_reclaim"] else 4) for r in recheck)
timed = replay("prefix", mixed)
bursts = replay("prefix-burst", burst)
for r in bursts:
    scaled = r["info"]["scale_reclaim"]
    assert len(r["refused"]) == r["info"]["ring_limit_hits"] == (0 if scaled else 4)
    assert r["info"]["ring_scaled_slices"] == (84 if scaled else 0)
hot = timed[4]["info"]["owners"][1]
assert hot["storage_refusals"] == hot["ring_limit_hits"] == 2
assert sum(r["CAPACITY"]["refused"] for r in timed) == 2
assert all(r["GET"]["p99_ns"] >= 250000 for r in timed)
for path, v in [
    ((0, "info", "scale_reclaim"), 1),
    ((1, "info", "owners", 2, "ring_early_slices"), 1000000),
    ((2, "info", "owners", 2, "ring_async_extents"), 0),
    ((3, "info", "owners", 0, "ring_scaled_slices"), 1),
    ((4, "info", "owners", 1, "ring_limit_hits"), 3),
    ((5, "windows", 0, "sets"), 0),
    ((6, "info", "owners", 1, "key_limit_refusals"), 1),
    ((7, "checked"), 4607),
]:
    reject(mixed, timed, path, v)
for path, v in [
    ((0, "refused"), [[1, 2]] * 4),
    ((1, "info", "ring_limit_hits"), 1),
    ((2, "info", "pages_written"), 1),
    ((3, "info", "ring_scaled_slices"), 1),
    ((4, "seastar"), 0),
    ((5, "latest", 0), 19),
    ((6, "reopened"), 0),
    ((7, "info", "logical_bytes"), 1),
]:
    reject(burst, bursts, path, v)
