# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the socket comparisons from the recorded schedules and cold checks."""
from copy import deepcopy
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root/"ci"))
from owner_socket_report import check_routes, live_tables, load, series, tables
from reclaim_reads_report import compare


def rejects(call):
    try:
        call()
    except ValueError:
        return
    raise AssertionError("invalid trial accepted")


data = root/"docs/results"
doc = (root/"docs/owner-sockets.md").read_text()
for tag, rate, seconds in (("pilot", 16000, 8), ("minute", 3000, 60)):
    rows = load(data/f"docker-owner-sockets-{tag}.jsonl")
    results = list(series(rows, rate, seconds))
    assert "\n".join(tables(results)) in doc
    assert all(r["get"] >= 0.250 and 0 < r["late_rtt"] <= r["late"] for r in results)
    assert [r["forwarded"] for r in results[1:4]] == [rate*seconds*3//4, 0, rate*seconds]
    assert sum(sum(row["checked"]) for row in rows) == 58000 * len(results)
    assert all(row["LOAD"]["completed"] == rate*seconds for row in rows)
    rejects(lambda: list(series(rows[:-1], rate, seconds)))
    bad = deepcopy(rows[1])
    bad["ROUTES"]["to0"] += 1
    bad["ROUTES"]["to1"] -= 1
    rejects(lambda: check_routes(bad, "mixed"))
    bad = deepcopy(rows[0])
    bad["ROUTES"]["lane1"] = bad["ROUTES"]["lane0"]
    rejects(lambda: check_routes(bad, "single"))
    if tag == "pilot":
        bad = deepcopy(rows)
        bad[0]["reopened"] = bad[0]["end"]["commit_generations"] - 1
        rejects(lambda: list(series(bad, rate, seconds)))
        bad = deepcopy(rows)
        bad[0]["verify_writes"][0] += 4096 * 3
        rejects(lambda: list(series(bad, rate, seconds)))
        bad = deepcopy(rows)
        bad[1]["seed"]["preparation"]["elapsed_ns"] += 1
        rejects(lambda: list(series(bad, rate, seconds)))

live = compare(data/"reclaim-reads/socket-turnover", "ULLU", settled=True)
assert "\n".join(live_tables(live)) in doc
for r, policy in zip(live, ("mixed", "local", "local", "mixed"), strict=True):
    counts = r["routing"]["forwarded"]
    assert r["routing"]["mode"] == policy
    assert (counts["gets"], counts["sets"]) == ((114750, 20250) if policy == "mixed" else (0, 0))
    assert r["keys"] == 16000 and r["sets"] == 27000 and r["gets"] == 153000 and r["expired"] == 999
    assert r["p99_ms"] >= .250 and r["settlement"]["repeated"] == 11000
    assert min(r["settlement"]["wraps"]) >= 1 and r["settlement"]["min_foreground_turns"] > 1

assert sum(r["turnover"]["seconds"] for r in live) == 35
assert all(r["turnover"]["by_second"] <= 52 and r["turnover"]["seconds"] == r["turnover"]["missed"]
           for r in live)
for mixed, local in ((live[0], live[1]), (live[3], live[2])):
    assert local["rtt_p99_ms"] < mixed["rtt_p99_ms"] and local["p99_ms"] > mixed["p99_ms"]
for mixed, local in ((results[1], results[2]), (results[6], results[5])):
    assert mixed["get"] > local["get"] and mixed["prior_pct"] > 99
