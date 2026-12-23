# SPDX-License-Identifier: BUSL-1.1
"""Reconcile foreground page pacing, subsequent work, and independent cold recovery."""
import argparse
import json
from pathlib import Path
import re

from durable_report import check
from feedback_trial import cases, FIXTURES
from reclaim_reads_report import cleaning_plan
from settle_cleaning import verify_settlement
from live_schedule import Versions, sets_per_span, writes
from stream_check import fields, verify
from cycle_ledger import shard
import recovery_audit

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/feedback"


def summarize(row, stream, plan, arm, fixture):
    count, rate, seconds = FIXTURES[fixture]
    r = row["recovered"]
    live = r["live"]
    check(all(r[k] == v for k, v in stream.items() if k not in ("checked", "timing")) and
          r["checked"] == count == live["count"] == row["load"]["written"] and
          live["first"] + count == 10**11 and live["paired_pttl"] is True and live["owners"] == 4 and
          live["commands"] == r["commands"] == rate * seconds and live["ttl_ms"] == 100 and
          plan["rate"] == rate and plan["seconds"] == seconds and plan["clients"] == 500 and
          plan["owner_window"] == 16 and plan["poll_workers"] == 2, "different schedule or scan")
    routes = row["load"]["routing"]
    check(row["pages_per_owner"] == routes["pages_per_shard"] and
          row["trial_pct"] == routes["ring_start_pct"] == 75 and row["reopen_pct"] == 95 and
          row["recording"] == "plain" and not row["coalesce_sets"] and
          row["before"]["storage_refusals"] == row["before"]["cache_mib"] == 0, "different server settings")
    check(len(row["hashes"]) == len(set(row["hashes"])) == 4 and
          all(re.fullmatch("[0-9a-f]{64}", h) for h in row["hashes"]), "invalid image identities")
    bounds = cleaning_plan(live, routes, rate)
    versions = Versions(count, live["commands"])
    coverage = versions.coverage(live["ttl_ms"])
    counts = r["owner_counts"]
    prefix = [writes(i % 20, n) for i, n in enumerate(stream["last_round_per_socket"])]
    expected = {k: [0]*4 for k in ("keys", "sets", "changed", "expired", "sets_in_window")}
    for offset in range(count):
        owner = shard((live["first"] + offset).to_bytes(8, "little"), 4)
        v, visits, within = versions.history(offset, prefix)
        expected["keys"][owner] += 1
        expected["changed"][owner] += bool(visits)
        expected["sets"][owner] += visits
        expected["sets_in_window"][owner] += within
        expected["expired"][owner] += bool(v and (v-1)//20 % 16 == 0)
    check(all(counts[k] == values for k, values in expected.items()) and
          counts["persistent"] == [n-e for n, e in zip(expected["keys"], expected["expired"])],
          "different per-owner verification or write cutoff")
    check(counts["keys"] == routes["observed_keys"] and
          counts["sets"] == [o["sets"] for o in bounds["owners"]] and
          counts["persistent"] == counts["observed_keys"] and
          all(sum(counts[k]) == coverage[k] for k in ("keys", "sets", "changed", "persistent", "expired")) and
          r["persistent"] == coverage["persistent"] and r["expired"] == coverage["expired"],
          "different recovered population")
    required = sets_per_span(row["pages_per_owner"])
    check(r["turnover"] == dict(sets_required_per_owner=required, pages_per_owner=row["pages_per_owner"],
                                in_window=min(counts["sets_in_window"]) >= required,
                                after_drain=min(counts["sets"]) >= required), "incorrect turnover claim")
    recovery_audit.validate(row["audit"], row["recovery_bytes"], counts)
    settled = verify_settlement(row, coverage, bounds)
    reasons = ("growth", "timer", "pressure")
    extra = ("extended", "shortened") if arm.feedback else ()
    for phase in ("pacing", "idle_pacing"):
        sample = row[phase]
        check(sample["feedback"] is arm.feedback and len(sample["owners"]) == 4 and
              all(set(o) == set(reasons+extra) and all(type(n) is int and n >= 0 for n in o.values())
                  for o in sample["owners"]), "wrong pacing mode or counters")
    active, idle = row["pacing"]["owners"], row["idle_pacing"]["owners"]
    check(sum(o["ring_async_commits"] for o in row["settlement"]["verified"]) ==
          row["before"]["checkpoints"], "inconsistent final cleanup total")
    shared = ("inflight", "ring_async_commits", "ring_data_pages", "ring_retired_pages",
              "ring_relocated_pages", "ring_wraps", "pages_written")
    check(len(row["owners"]) == 4 and all(o[key] == end[key]
          for o, end in zip(row["owners"], row["settlement"]["verified"]) for key in shared),
          "different final owner counters")
    for a, b, end, disk in zip(active, idle, row["settlement"]["verified"], row["audit"]["start"]):
        # The offline cursor includes at most two unused pages at the wrap.
        check(end["commit_generations"] == disk["generation"] and end["keys"] == disk["indexed"] and
              0 <= disk["pages"] - end["ring_data_pages"] <= 2, "reopened a different owner image")
        commits = end["ring_async_commits"]
        check(all(a[k] <= b[k] for k in b) and sum(b[k] for k in reasons) < commits and
              sum(b[k] for k in extra) <= commits, "impossible cleaner accounting")
    stop = row["settlement"]["stop"]
    timing = stream["timing"]
    check(0 <= timing["blocked_ns"] <= timing["dispatch_ns"] ==
          timing["blocked_ns"] + timing["other_ns"], "invalid GET dispatch accounting")
    return dict(trial=arm.name, get_ms=r["get_p99_ns"]/1e6, set_ms=r["deadlines"]["set_p99_ns"]/1e6,
                dispatch_ms=timing["dispatch_p99_ns"]/1e6, rtt_ms=timing["rtt_p99_ns"]/1e6,
                blocked_fraction=timing["blocked_ns"]/max(1, timing["dispatch_ns"]),
                missed=r["deadlines"]["missed_seconds"], peak=r["peak_backlog"],
                backlog=r["deadlines"]["final_backlog"], min_sets=min(counts["sets_in_window"]),
                turns=3*min(counts["sets_in_window"])/(row["pages_per_owner"]-2),
                commits=sum(o["ring_async_commits"] for o in stop),
                published=settled["published_bytes"], total=sum(row["controller_bytes"]),
                idle_ms=settled["observed_ms"], ratio=settled["stop_ratio"],
                final_commits=row["before"]["checkpoints"], wraps=settled["wraps"],
                **{k: sum(o[k] for o in active) for k in reasons + extra})


def series(root, fixture):
    rows, identities = [], set()
    for arm in cases(fixture):
        path = root/arm.name
        row = json.loads((path/"verified.json").read_bytes())
        stream = verify(path/"stream.txt", deadlines=True, timing=True)
        with (path/"stream.txt").open() as log:
            plan = fields(log.readline().split())
        rows.append(summarize(row, stream, plan, arm, fixture))
        identities.add((tuple(row["hashes"]), stream["digest"], stream["live"]["seed_sha256"]))
    check(len(identities) == 1, "different initial data or mutation stream")
    return rows


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    cli.add_argument("fixture", choices=FIXTURES)
    args = cli.parse_args()
    for result in series(args.root, args.fixture):
        print(json.dumps(result, sort_keys=True))
