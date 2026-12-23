# SPDX-License-Identifier: BUSL-1.1
"""Locate unfinished requests and the first 250 µs of each late GET on a split-socket run."""
import argparse
from collections import Counter
import heapq
import json
from pathlib import Path
import re

from inbox_report import analyze, check, fields, receipt
from live_stages import NS, BUDGET
from rate_sweep import arguments, cases
from reclaim_reads_report import control_trigger
import recovery_audit
from route_report import STAGES

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/rates"
PHASES = ("previous", "dispatch", "window", "exchange")
GET_STAGES = set(PHASES[:3]) | (set(STAGES) - {"pacing", "blocked", "flush", "descriptor", "final_flush"})
SEGMENTS = ("before_send", "round_trip", "queue", "service", "data")


class Timeline:
    def __init__(self, plan):
        self.seconds = plan["seconds"]
        self.delta = [Counter() for _ in range(self.seconds+2)]
        self.late = [0] * self.seconds
        self.completed = [0] * plan["clients"]
        self.puts = [0] * plan["clients"]
        self.by_owner = [0] * plan["preload_owners"]
        self.crossing = Counter()
        self.tail_size = (plan["rate"] * self.seconds * 17 + 1999) // 2000
        self.slowest = []
        self.durations = {k: [] for k in SEGMENTS}
        self.last = 0

    def interval(self, name, due, a, b):
        # Only due < t counts as offered. At t == b the *next* stage owns
        # the request, or it has completed. Avoid one loop per delayed second.
        first = max(due//NS + 1, (a+NS-1)//NS)
        end = min(self.seconds+1, (b+NS-1)//NS)
        if first < end:
            self.delta[first][name] += 1
            self.delta[end][name] -= 1

    def add(self, slot, sock, owner, write, due, prior, eligible, sent, issued, finish, spans):
        self.last = max(self.last, finish)
        ready = max(due, prior)
        endpoints = (due, ready, eligible, sent, finish)
        for i, name in enumerate(PHASES):
            self.interval(name, due, endpoints[i], endpoints[i+1])
        if write:
            self.interval("sets", due, due, finish)
        if finish <= self.seconds * NS:
            self.completed[sock] += 1
            self.puts[sock] += write
            self.by_owner[owner] += write
        if not write:
            self.durations["before_send"].append(sent-due)
            self.durations["round_trip"].append(finish-sent)
            self.durations["service"].append(finish-issued)
            for k in ("queue", "data"):
                self.durations[k].append(next((b-a for name, a, b in spans if name == k), 0))
            # Keep detailed times for the slowest one percent, earlier slot first on ties.
            sample = (finish-due, -slot)
            if len(self.slowest) < self.tail_size or sample > self.slowest[0][:2]:
                parts = dict(previous=ready-due, dispatch=eligible-ready, window=sent-eligible)
                for name, a, b in spans:
                    parts[name] = parts.get(name, 0) + b-a
                check(sum(parts.values()) == finish-due, "missing GET time")
                heapq.heappush(self.slowest, (*sample, parts))
                if len(self.slowest) > self.tail_size:
                    heapq.heappop(self.slowest)
        # Equality is a deadline miss. Attribute it to the interval ending
        # at the threshold, even if an adjacent interval has zero duration.
        deadline = due + BUDGET
        if not write and finish >= deadline:
            self.late[due//NS] += 1
            if deadline <= sent:
                stage = next(k for k, b in zip(PHASES[:3], endpoints[1:4]) if b >= deadline)
            else:
                stage = next((k for k, a, b in spans if a < deadline <= b), None)
                check(stage is not None, f"GET {slot} deadline outside exchange")
            self.crossing[stage] += 1

    def windows(self):
        current = Counter()
        for second in range(1, self.seconds+1):
            current.update(self.delta[second])
            yield dict(second=second, **{k: current[k] for k in PHASES}, sets=current["sets"],
                       late=self.late[second-1], backlog=sum(current[k] for k in PHASES))

    def tail(self):
        stages = Counter()
        for _, _, parts in self.slowest:
            stages.update(parts)
        return dict(gets=len(self.slowest), ns=sum(t for t, _, _ in self.slowest),
                    min_ns=self.slowest[0][0], max_ns=max(t for t, _, _ in self.slowest), stages=dict(stages))

    def segments(self):
        return {k: dict(p99_ns=sorted(values)[(99*len(values)-1)//100],
                        late=sum(ns >= BUDGET for ns in values))
                for k, values in self.durations.items()}

    def verify(self, row):
        check(self.completed == row["completed_per_socket"] and self.puts == row["sets_in_window_per_socket"]
              and self.by_owner == row["owner_counts"]["sets_in_window"], "different completion prefixes")
        check(max(0, self.last - self.seconds*NS) == row["deadlines"]["drain_ns"], "wrong drain time")
        check(sum(self.crossing.values()) == row["late_gets"], "different late GET count")


def replay(folder):
    plan, row, stop = receipt(folder)
    check(stop is None, "rate comparison requires all replies")
    timeline = Timeline(plan)
    trace = analyze(folder, observe=timeline.add)
    timeline.verify(row)
    return dict(digest=trace["digest"], client_sha256=trace["client_sha256"], server_sha256=trace["server_sha256"],
                crossing=dict(timeline.crossing), tail=timeline.tail(), segments=timeline.segments(),
                windows=list(timeline.windows()))

def validate_trial(case, plan, row, trial, *, clients=500):
    counts = row["owner_counts"]
    keys = [3997, 3911, 4029, 4063]
    expected = dict(clients=clients, preload_owners=4, keys=16000, live_first=99999984000, poll_workers=2,
                    rate=case.rate, seconds=case.seconds, owner_window=16, churn_ms=100, max_value_bytes=8192)
    check(all(plan[k] == v for k, v in expected.items()) and counts["keys"] == keys and
          counts["observed_keys"] == counts["persistent"] and sum(counts["persistent"]) == 16000-row["expired"]
          and sum(counts["sets"]) == row["commands"] * 3//20 and trial["load"]["written"] == 16000
          and trial["load"]["routing"]["observed_keys"] == keys, "different load or schedule")
    routes = trial["load"]["routing"]
    pct = control_trigger(row["live"], routes, case.rate) if case.no_clean else 75
    if case.trigger is not None:
        from trigger_trial import thresholds
        expected_pct = thresholds(case, control_trigger(row["live"], routes, case.rate))
        pct = max(expected_pct)
        check(trial["thresholds"] == expected_pct and trial["owner_cpus"] == [2, 4, 6, 8] and
              trial["client_cpus"] == [10, 11] and all([g["cpu"] for g in trial[k]["groups"]] == [1]
              for k in ("opening", "closed")), "different trigger or CPU placement")
        check([o["ring_async_commits"] > 0 for o in trial["owners"]] == [p == 75 for p in expected_pct],
              "unexpected cleaning on owner")
    if case.no_clean:
        check(trial["before"]["checkpoints"] == 0 and not any(o["ring_async_commits"] for o in trial["owners"]),
              "control reached cleaning")
    check(trial["pages_per_owner"] == routes["pages_per_shard"] == 16516 and routes["ring_start_pct"] == 75 and
          trial["trial_pct"] == pct and trial["reopen_pct"] == 95 and
          trial["before"]["storage_refusals"] == trial["before"]["cache_mib"] == 0 and
          trial["coalesce_sets"] is case.combine and len(trial["owners"]) == len(trial["hashes"]) ==
          len(set(trial["hashes"])) == len(trial["controller_bytes"]) == len(trial["recovery_bytes"]) == 4,
          "different geometry, policy or restart")
    check(all(re.fullmatch("[0-9a-f]{64}", h) for h in trial["hashes"]) and
          all(type(n) is int and n >= 0 and not n % 4096 for n in trial["controller_bytes"] + trial["recovery_bytes"])
          and sum(trial["controller_bytes"]) >= trial["before"]["pages_written"] * 4096 > 0,
          "invalid controller measurements")
    if "audit" in trial:
        recovery_audit.validate(trial["audit"], trial["recovery_bytes"], counts)
    else:
        # INFO precedes process loss. This is an upper bound, not evidence
        # for which commit was selected by the restart.
        pending = trial["before"]["keys"] - row["persistent"]
        check(0 <= pending <= row["expired"] and sum(trial["recovery_bytes"]) <= pending * 8192,
              "cold writes exceed pending expiry bound")
    for owner, sets in zip(trial["owners"], counts["sets"]):
        commands, members = owner["group_commands"], owner["group_extents"]
        check(0 <= commands <= members <= sets and bool(commands) == bool(members)
              and (case.combine or members == commands), "inconsistent SET grouping")


def validate(folder, case, plan, row, trial, timeline):
    validate_trial(case, plan, row, trial)
    counts = row["owner_counts"]
    check(all(re.fullmatch("[0-9a-f]{64}", timeline[k+"_sha256"]) for k in ("client", "server")),
          "invalid recording fingerprints")
    tail = timeline["tail"]
    misses = timeline["crossing"]
    segments = timeline["segments"]
    check(set(segments) == set(SEGMENTS) and all(
        0 <= s["late"] <= row["late_gets"] and 0 <= s["p99_ns"] <= tail["max_ns"] and
        (s["p99_ns"] < BUDGET) == (100*s["late"] <= row["deadlines"]["gets"]) for s in segments.values()),
        "invalid GET interval summary")
    for k, part in (("round_trip", "queue"), ("round_trip", "service"), ("service", "data")):
        check(all(segments[k][m] >= segments[part][m] for m in ("p99_ns", "late")), "impossible nested interval")
    check(timeline["digest"] == row["digest"] and set(misses) <= GET_STAGES
          and set(tail["stages"]) <= GET_STAGES and sum(misses.values()) == row["late_gets"]
          and tail["gets"] == (row["deadlines"]["gets"]+99)//100
          and tail["min_ns"]*tail["gets"] <= tail["ns"] <= tail["max_ns"]*tail["gets"]
          and tail["ns"] == sum(tail["stages"].values())
          and all(type(n) is int and n >= 0 for n in [*misses.values(), *tail["stages"].values()]),
          "unbalanced GET timing")
    windows = timeline["windows"]
    client = [fields(s.split()[1:]) for s in (folder/"stream.txt").read_text().splitlines()
              if s.startswith("WINDOW ")]
    check(len(windows) == len(client) == case.seconds, "missing boundary samples")
    for observed, source in zip(windows, client):
        check(all(type(n) is int and n >= 0 for n in observed.values()) and
              all(observed[k] == source[k] for k in ("second", "late", "backlog")) and
              sum(observed[k] for k in PHASES) == source["backlog"] and
              observed["sets"] <= min(source["backlog"], observed["second"] * case.rate * 3//20),
              "different window or unfinished requests")
    check(windows[-1]["sets"] + sum(counts["sets_in_window"]) == sum(counts["sets"]),
          "unfinished writes disagree with cold scan")


def summarize(folder, case, raw=False):
    plan, row, stop = receipt(folder)
    check(stop is None, "interrupted run")
    trial = json.loads((folder/"verified.json").read_text())
    saved = folder/"profile.json"
    timeline = replay(folder) if raw else json.loads(saved.read_text())
    validate(folder, case, plan, row, trial, timeline)
    if raw:
        if saved.exists():
            check(json.loads(saved.read_text()) == timeline, "replay disagrees with saved report")
        else:
            with saved.open("x") as f:
                json.dump(timeline, f, sort_keys=True)
                f.write("\n")
    windows = timeline["windows"]
    unsent = [w["backlog"]-w["exchange"] for w in windows]
    counts = row["owner_counts"]
    return dict(name=case.name, rate=case.rate, combine=case.combine, digest=row["digest"], hashes=trial["hashes"],
                commands=row["commands"], keys=row["checked"], sets=sum(counts["sets"]),
                timely=sum(counts["sets_in_window"]), expired=row["expired"], tail=timeline["tail"],
                crossing=timeline["crossing"], segments=timeline["segments"],
                get_ns=row["get_p99_ns"], set_ns=row["deadlines"]["set_p99_ns"],
                late=row["late_gets"], sample_count=len(windows), unissued_samples=sum(n > 0 for n in unsent),
                unissued_peak=max(unsent), unissued_end=unsent[-1], peak=row["peak_backlog"],
                end=windows[-1]["backlog"], drain_ns=row["deadlines"]["drain_ns"],
                group_members=sum(o["group_extents"] for o in trial["owners"]),
                group_commands=sum(o["group_commands"] for o in trial["owners"]),
                checkpoints=trial["before"]["checkpoints"], written=sum(trial["controller_bytes"]),
                audited="audit" in trial, recovery_bytes=sum(trial["recovery_bytes"]))


def series(root=ARCHIVE, trials=None, raw=False):
    result = [summarize(root/c.name, c, raw) for c in (cases() if trials is None else trials)]
    check(result and all((r["digest"], r["hashes"], r["audited"]) ==
                         (result[0]["digest"], result[0]["hashes"], result[0]["audited"])
                         for r in result), "different workload or controller images")
    return result


def table(rows):
    print("| Run | GET p99 ms | Data p99 ms | Peak | Seconds with unsent | Unsent at end | "
          "Unfinished at end | SETs by end | Drain ms | Cold KiB |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        data = r["segments"]["data"]["p99_ns"]
        print(f'| {r["name"]} | {r["get_ns"]/1e6:.2f} | {data/1e6:.2f} | {r["peak"]:,} | '
              f'{r["unissued_samples"]}/{r["sample_count"]} | {r["unissued_end"]:,} | {r["end"]:,} | '
              f'{r["timely"]:,} | {r["drain_ns"]/1e6:.2f} | {r["recovery_bytes"]//1024} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path, nargs="?", default=ARCHIVE)
    arguments(cli)
    cli.add_argument("--replay", action="store_true", help="rebuild from both raw recordings and save or check timelines")
    cli.add_argument("--markdown", action="store_true", help="print one row per trial")
    args = cli.parse_args()
    rows = series(args.root, cases(args.rates, args.commands, args.cleaning_control), args.replay)
    if args.markdown:
        table(rows)
    else:
        for result in rows:
            print(json.dumps(result, sort_keys=True))
