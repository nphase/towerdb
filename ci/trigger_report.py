# SPDX-License-Identifier: BUSL-1.1
"""Account for all in-flight operations while a destination's client window is full."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path

from durable_report import check
from route_report import STAGES
from trigger_trial import cases

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/trigger"
PHASES = set(STAGES[2:]) | {"probe"}
CLEAN = ("sources", "drain", "staging", "publish")


def integrate(intervals, limit):
    """Count waiting ns and stage occupation, weighted by the number waiting."""
    events = []
    for a, b, name in intervals:
        check(0 <= a <= b, "invalid occupancy span")
        if b > a:
            events.extend(((a, name, 1), (b, name, -1)))
    last = waiting = active = full = total = over = 0
    occupants, maintenance = Counter(), Counter()
    cost, queued = Counter(), Counter()
    for t, k, delta in sorted(events):
        if t > last and waiting:
            duration = (t-last) * waiting
            total += duration
            if active == limit:
                full += duration
                for name, n in occupants.items():
                    if n:
                        cost[name] += duration * n
                count = occupants["queue"]
                if count:
                    for name, n in maintenance.items():
                        if n:
                            queued[name] += duration * count
            elif active > limit:
                # A send sample can precede the actual permit acquisition.
                over += duration
        if k == "window":
            waiting += delta
        elif k in PHASES:
            occupants[k] += delta
            active += delta
        else:
            check(k in CLEAN or k == "expiry", "unknown maintenance interval")
            maintenance[k] += delta
        last = t
    check(waiting == active == 0 and not any(maintenance.values()) and sum(cost.values()) == full * limit
          and sum(queued.values()) <= cost["queue"], "unbalanced occupancy")
    return dict(wait_ns=total, full_ns=full, over_ns=over, stages=dict(cost), maintenance=dict(queued))


def measure(path, sockets, limit, origin):
    jobs = json.loads(gzip.decompress((path/"maintenance.json.gz").read_bytes()))["jobs"]
    intervals = [[] for _ in jobs]
    for i, records in enumerate(jobs):
        for kind, points in records:
            names = CLEAN if kind == "C" else ("expiry",)*4
            for a, b, name in zip(points, points[1:], names):
                if b > origin:
                    intervals[i].append((max(a-origin, 0), b-origin, name))
    for records in sockets.values():
        for _, owner, _, _, _, _, parts in records:
            for name, a, b in parts:
                if name != "dispatch":
                    intervals[owner].append((a, b, name))
    return [integrate(spans, limit) for spans in intervals]


def validate(profile, row, triggers):
    charts = profile["occupancy"]
    maintenance = profile["maintenance"]
    check(len(charts) == len(triggers) == 4 and all((start is not None) == (count > 0) == (pct == 75)
          for start, count, pct in zip(maintenance["starts"], maintenance["counts"], triggers)),
          "unexpected maintenance recording")
    for o, info, pct in zip(charts, row["owner_window"]["owners"], triggers, strict=True):
        cost, queued = o["stages"], o["maintenance"]
        check(0 <= o["full_ns"] <= o["full_ns"]+o["over_ns"] <= o["wait_ns"] == info["wait_ns"] and
              set(cost) <= PHASES and set(queued) <= set(CLEAN) | {"expiry"} and
              all(type(n) is int and n >= 0 for n in (*cost.values(), *queued.values())) and
              sum(cost.values()) == o["full_ns"]*16 and sum(queued.values()) <= cost.get("queue", 0) and
              (pct == 75 or not any(queued.get(k) for k in CLEAN)), "invalid stage exposure")
    check(all(sum(o[k] for o in charts) == profile[k] for k in ("full_ns", "over_ns")),
          "full-window time differs from ticket replay")


def summarize(root, case, *, save=False, raw=False):
    from owner_lanes_report import summarize as summary
    path = root/case.name
    stats = summary(path, case, save=save, raw=raw)
    trial = json.loads((path/"verified.json").read_bytes())
    row, profile = trial["recovered"], stats["profile"]
    check(trial["closed"]["bytes_written"] == trial["controller_bytes"] and
          not any(trial["opening"]["bytes_written"]) and
          trial["closed"]["tick_rate"] == trial["opening"]["tick_rate"] > 0, "different target counters")
    if profile:
        validate(profile, row, trial["thresholds"])
    check(("resume" in trial) == bool(case.resume), "inconsistent resumption recording")
    if case.resume:
        from reclaim_reads_report import resumption
        cleaner = [dict(commits=o["ring_async_commits"]) for o in trial["owners"]]
        activity = resumption(dict(trial, cleaner=cleaner), "M" if case.resume == "maintenance" else "I")
        check(activity["depth"] == 8 and activity["maintenance_gets"]+activity["independent_gets"] <= 20400
              and all(a["async_commits"] == b["async_commits"] for a, b in
                      zip(trial["resume"]["owners"], trial["owners"])), "invalid advance counts")
        stats["advances"] = activity
    return dict(stats, digest=row["digest"], thresholds=trial["thresholds"], missed=row["over_budget_seconds"],
                commits=[o["ring_async_commits"] for o in trial["owners"]], written=sum(trial["controller_bytes"]))


def series(root, advance=False, **options):
    results = [summarize(root, c, **options) for c in cases(advance)]
    check(all(r["hashes"] == results[0]["hashes"] and r["schedule"] == results[0]["schedule"] and
              r["digest"] == results[0]["digest"] for r in results), "different initial images or workload")
    return results


def crossing(path):
    """What worked on the GET's destination between arrival and a 47 ms wait?"""
    from hashlib import sha256
    from itertools import pairwise
    from live_stages import REQUEST
    from owner_lanes_report import FLOOR, replay
    from pcie_queue import union

    profile = replay(path, occupancy=True)
    first = profile["first"]
    check(first is not None, "no GET reached the comparison threshold")
    trial = json.loads((path/"verified.json").read_bytes())
    row = trial["recovered"]
    validate(profile, row, trial["thresholds"])
    raw = gzip.decompress((path/"requests.bin.gz").read_bytes())
    records = gzip.decompress((path/"maintenance.json.gz").read_bytes())
    check(sha256(raw).hexdigest() == profile["server_sha256"] and
          sha256(records).hexdigest() == profile["maintenance"]["sha256"], "recording changed")
    data = json.loads(records)
    owner = first["owner"]
    rate = row["commands"] // row["seconds"]
    start = data["origin"] + first["slot"] * 10**9 // rate
    end = start + FLOOR
    groups = {}
    spans = {k: [] for k in ("get", "set", "expiry", "clean")}
    for r in REQUEST.iter_unpack(raw):
        # Issue through ready. A group's followers can have different
        # issue and submission times but share all four completions.
        if r[4] == owner and r[6] < end and r[11] > start:
            a, b = max(r[6], start), min(r[11], end)
            spans["get" if r[2] == 1 else "set"].append((a, b))
            if r[2] == 2:
                times = r[8:12]
                earliest, latest = groups.get(times, (r[6], r[7]))
                groups[times] = min(earliest, r[6]), max(latest, r[7])
    for k, times in data["jobs"][owner]:
        if times[0] < end and times[-1] > start:
            spans["clean" if k == "C" else "expiry"].append((max(start, times[0]), min(end, times[-1])))
    merged = {k: union(v) for k, v in spans.items()}
    # There are at most 24,000 commands. Sweep the merged intervals
    # once so simultaneous reads never double-count a group or a sweep.
    events = [(t, k, delta) for k, ranges in merged.items() for a, b in ranges
              for t, delta in ((a, 1), (b, -1)) if a < b]
    events.extend([(start, "", 0), (end, "", 0)])
    active, partition = set(), Counter()
    for (a, k, delta), (b, _, _) in pairwise(sorted(events)):
        if delta > 0:
            active.add(k)
        elif delta < 0:
            active.remove(k)
        if b > a:
            partition["+".join(sorted(active)) or "other"] += b-a
    check(sum(partition.values()) == FLOOR, "unaccounted crossing interval")
    grouped = Counter()
    for stamps, begin in groups.items():
        for k, (a, b) in zip(("prepare", "data", "flush", "descriptor", "final_flush"),
                             pairwise(begin + stamps), strict=True):
            check(a <= b, "invalid publication stage")
            grouped[k] += max(0, min(b, end) - max(start, a))
    durations = {k: sum(b-a for a, b in v) for k, v in merged.items()}
    check(sum(grouped.values()) == durations["set"], "overlapping foreground publications")
    return dict(owner=owner, slot=first["slot"], due_ns=start-data["origin"], threshold_ns=FLOOR,
                overlapping_groups=len(groups), partition_ns=dict(partition),
                union_ns=durations, publication_ns=dict(grouped))


def rotation_table(rows):
    yield "| Trial | GET p99 ms | SET p99 ms | Timely SETs | Backlog | Commits | First cleaning ms | First long GET due ms | Queue head owner | Most full-window wait |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        start = first = head = peak = "–"
        p = r["profile"]
        if p:
            starts = [s for s in p["maintenance"]["starts"] if s is not None]
            if starts:
                start = f"{min(starts)/1e6:,.2f}"
            if p["first"]:
                first = f"{p['first']['slot']/8:,.2f}"
                head = p["first"]["head"]["owner"]
            waits = [o["full_ns"] for o in p["occupancy"]]
            if sum(waits):
                peak = f"{waits.index(max(waits))} ({max(waits)/sum(waits):.2%})"
        yield (f"| {r['name']} | {r['get_ms']:,.2f} | {r['set_ms']:,.2f} | {r['timely']:,} | "
               f"{r['backlog']:,} | {sum(r['commits']):,} | {start} | {first} | {head} | {peak} |")


def advance_table(rows):
    yield "| I / M | GET p99 ms I | GET p99 ms M | SET p99 ms I | SET p99 ms M | Timely I / M | Backlog I / M | Advanced in maintenance |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for left, right in zip(rows[::2], rows[1::2], strict=True):
        a, b = sorted((left, right), key=lambda r: r["name"][4])
        check(a["name"][4] == "I" and b["name"][4] == "M" and a["thresholds"] == b["thresholds"]
              and bool(a["profile"]) == bool(b["profile"]), "unpaired resumption policies")
        yield (f"| {a['name']} / {b['name']} | {a['get_ms']:,.2f} | {b['get_ms']:,.2f} | "
               f"{a['set_ms']:,.2f} | {b['set_ms']:,.2f} | {a['timely']:,} / {b['timely']:,} | "
               f"{a['backlog']:,} / {b['backlog']:,} | {b['advances']['maintenance_gets']:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    cli.add_argument("--advance", action="store_true")
    action = cli.add_mutually_exclusive_group()
    action.add_argument("--save", action="store_true")
    action.add_argument("--replay", action="store_true")
    action.add_argument("--crossing", metavar="TRIAL", help="show owner activity for the first long GET")
    args = cli.parse_args()
    if args.crossing:
        check(args.crossing in {c.name for c in cases(args.advance)}, "unknown trial")
        print(json.dumps(crossing(args.root/args.crossing), sort_keys=True))
        raise SystemExit
    for item in series(args.root, args.advance, save=args.save, raw=args.replay):
        print(json.dumps(item, sort_keys=True))
