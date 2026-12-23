# SPDX-License-Identifier: BUSL-1.1
"""Attribute waiting GETs to the earlier operations actually occupying their socket."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from itertools import accumulate
import gzip
import hashlib
import json
from pathlib import Path
import re

from inbox_report import analyze, check, fields, receipt, schedule
from owner_lanes_trial import cases
from rate_report import validate_trial
from route_report import STAGES
from queue_exposure import Maintenance


ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/owner-lanes"
FLOOR = 47_185_920  # Lower edge of the initial virtual PCIe GET p99 bucket.
PHASES = {"dispatch", "window", "probe"} | set(STAGES[2:])


class Arrivals:
    """Integral of the number of later GETs already due at time t."""
    def __init__(self, starts):
        self.times = starts
        self.prefix = list(accumulate(starts, initial=0))

    def after(self, due, t):
        lo, hi = bisect_right(self.times, due), bisect_right(self.times, t)
        return (hi - lo) * t - (self.prefix[hi] - self.prefix[lo])


def pressure(events, limit, workers):
    # A ticket can be waiting while fewer than limit requests have an
    # exchange in progress. Issuing a ticket and polling are separate.
    duration = Counter()
    for changes in events.values():
        last = waiting = active = 0
        for t, w, n in sorted(changes):
            if t > last:
                check(0 <= active < limit + workers and waiting >= 0, "impossible window occupancy")
                duration[active] += waiting * (t - last)
            waiting += w
            active += n
            last = t
        check(waiting == active == 0, "owner did not drain")
    # The send timestamp precedes the atomic check and verification
    # precedes release. Another worker can return a permit in between.
    return duration[limit], sum(duration.values()), sum(v for n, v in duration.items() if n > limit)


def chain(sockets, floor=FLOOR, leaders=None):
    stages = [Counter(), Counter()]
    cross = blocked = slow = already = heads = set_heads = 0
    worst = first = None
    for sock, records in sockets.items():
        all_reads, reads = [], defaultdict(list)
        for _, owner, write, due, *_ in records:
            if not write:
                all_reads.append(due)
                reads[owner].append(due)
        every = Arrivals(all_reads)
        same = {owner: Arrivals(times) for owner, times in reads.items()}
        head = None
        counted = False
        for slot, owner, write, due, prior, finish, parts in records:
            if due >= prior:
                head = (slot, write)
                leader = dict(slot=slot, owner=owner, write=bool(write),
                              phases=[[k, b-a] for k, a, b in parts if b>a])
                counted = False
            if not write:
                blocked += max(0, prior - due)
                if finish - due >= floor:
                    slow += 1
                    if not first or slot < first["slot"]:
                        first = dict(slot=slot, socket=sock, owner=owner, head=leader,
                                     ns=finish-due, waiting_ns=max(0, prior-due))
                    already += prior - due >= floor
                    if not counted:
                        heads += 1
                        if leaders is not None:
                            leaders.add(head[0])
                        set_heads += int(head[1])
                        counted = True
            # Each later GET due before this operation finishes has to
            # wait through the rest of it. Exclude this operation's own
            # wait for its predecessor so that nothing counts twice.
            start = max(due, prior)
            cursor = start
            for k, a, b in parts:
                check(cursor == a <= b and k in PHASES, "invalid or discontinuous socket service")
                cursor = b
                stages[write][k] += every.after(due, b) - every.after(due, a)
            check(cursor == finish, "missing socket service")
            cost = every.after(due, finish) - every.after(due, start)
            own = same.get(owner)
            cross += cost - (own.after(due, finish) - own.after(due, start) if own else 0)
            if cost and (not worst or cost > worst["ns"]):
                worst = dict(slot=slot, socket=sock, owner=owner, write=bool(write), ns=cost,
                             head=head[0], service_ns=finish-start)
    check(sum(sum(c.values()) for c in stages) == blocked, "lost previous-reply time")
    return dict(blocked_ns=blocked, cross_ns=cross, slow=slow, already=already, heads=heads,
                set_heads=set_heads, stages=[dict(c) for c in stages], first=first, worst=worst)


def exposure(path, origin, row, sockets, leaders, first):
    raw = gzip.decompress((path/"maintenance.json.gz").read_bytes())
    data = json.loads(raw)
    duration = row["seconds"]*10**9 + row["deadlines"]["drain_ns"]
    check(data["origin"] == origin and data["duration"] == duration and data["digest"] == row["digest"]
          and len(data["jobs"]) == len(data["bounds"]) == 4, "different maintenance trace")
    watches, counts, starts = [], [], []
    for jobs, (lo, hi) in zip(data["jobs"], data["bounds"]):
        check(lo <= 0 and hi >= duration, "maintenance capture too short")
        last = origin + lo
        for kind, points in jobs:
            check(kind in ("C", "E", "X") and len(points) == 5 and last <= points[0] and
                  points == sorted(points) and (kind != "X" or points[-2] == points[-1]),
                  "invalid maintenance phases")
            last = points[-1]
        watches.append(Maintenance(jobs))
        clean = [p[0] - origin for k, p in jobs if k == "C"]
        counts.append(len(clean))
        starts.append(clean[0] if clean else None)
    # Time counts once for each waiting command. The eight measured
    # phases come from four cleaner stages and four expiry stages.
    totals = {k: [0]*9 for k in ("window", "queue", "leaders", "first")}
    for records in sockets.values():
        for slot, owner, _, _, _, _, parts in records:
            for k, a, b in parts:
                if k not in ("window", "queue") or a == b:
                    continue
                charges = [b-a, *watches[owner].measure(origin+a, origin+b)]
                check(sum(charges[1:]) <= charges[0], "excess maintenance time")
                targets = [k]
                if k == "queue" and slot in leaders:
                    targets.append("leaders")
                    if slot == first["head"]["slot"]:
                        targets.append("first")
                for name in targets:
                    for i, ns in enumerate(charges):
                        totals[name][i] += ns
    return dict(sha256=hashlib.sha256(raw).hexdigest(), counts=counts, starts=starts, **totals)


def replay(path, *, occupancy=False):
    plan, row, stop = receipt(path)
    check(stop is None, "all replies required")
    sockets, events = defaultdict(list), defaultdict(list)

    def add(slot, sock, owner, write, due, prior, eligible, sent, issued, finish, spans):
        parts = [("dispatch", max(prior, due), eligible), ("window", eligible, sent)] + spans
        sockets[sock].append((slot, owner, write, due, prior, finish, parts))
        if sent > eligible:
            events[owner].extend(((eligible, 1, 0), (sent, -1, 0)))
        events[owner].extend(((sent, 0, 1), (finish, 0, -1)))

    trace = analyze(path, observe=add)
    full, total, over = pressure(events, plan["owner_window"], plan["poll_workers"])
    leaders = set()
    summary = chain(sockets, leaders=leaders)
    if (path/"maintenance.json.gz").exists():
        summary["maintenance"] = exposure(path, trace["clock_ns"], row, sockets, leaders, summary["first"])
    if occupancy:
        from trigger_report import measure
        summary["occupancy"] = measure(path, sockets, plan["owner_window"], trace["clock_ns"])
    check(summary["blocked_ns"] == trace["blocked_ns"], "different socket wait")
    return dict(summary, full_ns=full, over_ns=over, admission_ns=total, digest=row["digest"],
                client_sha256=trace["client_sha256"], server_sha256=trace["server_sha256"])


def validate_profile(p, row, plan, total):
    check(p["digest"] == row["digest"] and all(re.fullmatch("[0-9a-f]{64}", p[name+"_sha256"])
          for name in ("client", "server")), "different client or server trace")
    check(len(p["stages"]) == 2 and all(set(c) <= PHASES and all(type(n) is int and n >= 0
          for n in c.values()) for c in p["stages"]), "invalid preceding stage")
    check(sum(sum(c.values()) for c in p["stages"]) == p["blocked_ns"] == total and
          0 <= p["cross_ns"] <= total and (plan["live_format"] != 5 or not p["cross_ns"]),
          "inconsistent blocking or unexpected owner")
    check(p["admission_ns"] == sum(o["wait_ns"] for o in row["owner_window"]["owners"]) and
          0 <= p["over_ns"] <= p["full_ns"] + p["over_ns"] <= p["admission_ns"],
          "different ticket measurements")
    check(0 <= p["set_heads"] <= p["heads"] <= p["slow"] <= row["late_gets"] and
          0 <= p["already"] <= p["slow"] and p["already"]*FLOOR <= total and
          bool(p["first"]) == bool(p["slow"]) == bool(p["heads"]) and bool(p["worst"]) == bool(total),
          "impossible delay counts")
    if p["first"]:
        first = p["first"]
        head = first["head"]
        check(0 <= head["slot"] <= first["slot"] < row["commands"] and
              0 <= first["waiting_ns"] < first["ns"] and first["ns"] >= FLOOR and
              all(k in PHASES and n > 0 for k, n in head["phases"]) and
              (head["slot"] == first["slot"]) == (first["waiting_ns"] == 0),
              "invalid first slow GET or queue origin")
    if p["worst"]:
        w = p["worst"]
        check(0 < w["ns"] <= total and 0 <= w["head"] <= w["slot"] < row["commands"] and
              0 < w["service_ns"] and w["ns"] <= w["service_ns"] * row["deadlines"]["gets"],
              "impossible largest contribution")


def summarize(path, case, *, save=False, raw=False):
    plan, row, stop = receipt(path)
    trial = json.loads((path/"verified.json").read_bytes())
    live = row["live"]
    check(stop is None and "audit" in trial and trial["recording"] == case.recording and
          live["format"] == (5 if case.owner_lanes else 3) and live["paired_pttl"] is True and
          row["expired"] == 225 and row["persistent"] == 15775 and
          (trial["before"]["checkpoints"] > 0) != case.no_clean, "wrong policy or recovered values")
    validate_trial(case, plan, row, trial, clients=480)
    # Independent forward enumeration, including GETs and sockets with
    # no completions at the deadline. Compare wire counts to this schedule.
    labels = {"STREAM", "DISPATCH", "GET_SUM", "GET"}
    log = {line.split()[0]: fields(line.split()[1:]) for line in (path/"stream.txt").read_text().splitlines()
           if line.split()[0] in labels}
    sockets = Counter()
    by_owner = [0]*4
    through = [0]*4
    first, worst, leader = None, None, None
    profile = None
    if case.recording in ("sockets", "slices"):
        dest = path/"blocking.json"
        if save or raw:
            profile = replay(path, occupancy=case.trigger is not None)
            if save:
                dest.write_text(json.dumps(profile, sort_keys=True)+"\n")
            else:
                check(profile == json.loads(dest.read_bytes()), "different raw wait accounting")
        else:
            profile = json.loads(dest.read_bytes())
        validate_profile(profile, row, plan, log["DISPATCH"]["blocked_ns"])
        maintenance = profile.get("maintenance")
        check(bool(maintenance) == (case.recording == "slices"), "incorrect maintenance mode")
        if maintenance:
            check(re.fullmatch("[0-9a-f]{64}", maintenance["sha256"]) and
                  len(maintenance["starts"]) == len(maintenance["counts"]) == 4 and
                  bool(sum(maintenance["counts"])) != case.no_clean and
                  maintenance["window"][0] == profile["admission_ns"], "inconsistent maintenance summary")
            for name in ("window", "queue", "leaders", "first"):
                t = maintenance[name]
                check(len(t) == 9 and all(type(n) is int and n >= 0 for n in t) and
                      t[0] >= sum(t[1:]) and (not case.no_clean or not any(t[1:5])),
                      "invalid maintenance overlap")
            check(all(a <= b <= c for a, b, c in zip(maintenance["first"], maintenance["leaders"],
                                                       maintenance["queue"])), "unbalanced leader charges")
            first_ns = sum(n for k, n in profile["first"]["head"]["phases"] if k == "queue") if profile["first"] else 0
            check(maintenance["first"][0] == first_ns, "different first queue measurement")
        first, worst = profile["first"], profile["worst"]
        leader = first and first["head"]
    for slot, (i, seq, owner, write) in enumerate(schedule(plan)):
        sockets[("sets" if write else "gets")+str(i)] += 1
        if case.owner_lanes:
            check(i // 20 % 4 == owner, "connection changed destination")
        if write:
            by_owner[owner] += 1
            through[owner] += seq < row["completed_per_socket"][i]
        for record, socket in ((first, first), (leader, first), (worst, worst)):
            if record and record["slot"] == slot:
                check(record["owner"] == owner and record.get("write", False) == write and
                      socket["socket"] == i, "wrong slot for blocked request")
    check(all(sockets[k] == v for k, v in log["STREAM"].items() if k != "peak_per_lane") and
          by_owner == row["owner_counts"]["sets"] and through == row["owner_counts"]["sets_in_window"],
          "unexpected socket or owner schedule")
    return dict(name=case.name, hashes=trial["hashes"], schedule=dict(live, format=3),
                get_ms=row["get_p99_ns"]/1e6, set_ms=row["deadlines"]["set_p99_ns"]/1e6,
                rtt_ms=log["GET"]["rtt_p99_ns"]/1e6, late=row["late_gets"], timely=sum(through),
                backlog=row["deadlines"]["final_backlog"], elapsed_ns=log["GET_SUM"]["elapsed_ns"],
                blocked_ns=log["DISPATCH"]["blocked_ns"], cold_bytes=sum(trial["recovery_bytes"]),
                profile=profile)


def series(root, pilot=False, maintenance=False, **options):
    results = [summarize(root/c.name, c, **options) for c in cases(pilot, maintenance)]
    check(all(r["hashes"] == results[0]["hashes"] and r["schedule"] == results[0]["schedule"]
              for r in results), "different images or mutations")
    return results


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    subset = cli.add_mutually_exclusive_group()
    subset.add_argument("--pilot", action="store_true")
    subset.add_argument("--maintenance", action="store_true")
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--save", action="store_true", help="build profiles from the local recordings")
    mode.add_argument("--replay", action="store_true", help="compare every raw recording with its profile")
    args = cli.parse_args()
    for r in series(args.root, args.pilot, args.maintenance, save=args.save, raw=args.replay):
        print(json.dumps(r, sort_keys=True))
