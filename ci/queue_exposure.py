# SPDX-License-Identifier: BUSL-1.1
"""Partition every owner wait by concurrent GETs, SETs and maintenance, then replay the sockets."""
import argparse
import json
from pathlib import Path

from cycle_report import wire_order
from durable_report import check
from duty_report import capture
from lane_replay import METRICS, replay, verify_metrics
from pcie_queue import charge, read
from pcie_trace import REQUEST
from queue_overlap import Intervals

EARLIER, LATER, SET, MAINT = 1, 2, 4, 8
READS = EARLIER | LATER
CASES = ("observed", "later_alone", "reads_alone", "writes_alone", "maintenance_alone",
         "any_read", "any_write", "any_maintenance", "no_queue")
PHASES = ("clean_sources", "clean_drain", "clean_staging", "clean_publish", "expiry")


def partition(a, b, work):
    """Return the duration of each exact activity mask in [a,b) on one owner."""
    check(a <= b, "invalid waiting interval")
    result = [0]*16
    if a == b:
        return result
    points = []
    for x, y, entered, kind in work.between(a, b):
        if kind == EARLIER and entered > a:
            kind = LATER
        points.append((max(a, x), kind))
        points.append((min(b, y), -kind))
    # Multiple readers, or several members of one commit, can be active
    # simultaneously. Count their union once per waiting command.
    last, mask = a, 0
    counts = [0]*9
    for tick, change in sorted(points):
        result[mask] += tick-last
        k = abs(change)
        if change > 0:
            counts[k] += 1
            mask |= k
        else:
            counts[k] -= 1
            if not counts[k]:
                mask &= ~k
        last = tick
    result[0] += b-last
    check(mask == 0 and sum(result) == b-a, "unbalanced owner timeline")
    return result


def overlap(times, bits):
    return sum(t for mask, t in enumerate(times) if mask & bits)


def discounts(times):
    return (0, times[LATER], sum(times[1:4]), times[SET], times[MAINT],
            overlap(times, READS), overlap(times, SET), overlap(times, MAINT), sum(times))


class Maintenance:
    """Disjoint owner-local maintenance slices including concurrent foreground work."""
    def __init__(self, jobs):
        self.groups = []
        for clean in (True, False):
            windows = [p for kind, p in jobs if (kind == "C") == clean]
            self.groups.append((windows, [p[-1] for p in windows]))

    def measure(self, a, b):
        times = []
        for windows, ends in self.groups:
            phases = [0]*4
            charge(phases, windows, ends, a, b)
            times.extend(phases)
        return times


def phase_costs(phases):
    return (*phases[:4], sum(phases[4:]))


def collect(folder, item):
    raw, slices, _, _ = capture(folder, item)
    owners = [[(stamps[0], stamps[-1], 0, MAINT) for _, stamps in jobs] for jobs in slices]
    for x in REQUEST.iter_unpack(raw):
        check(x[2] in (1, 2) and x[4] < 4, "unexpected command")
        owners[x[4]].append((x[6], x[11], x[16] or x[5], EARLIER if x[2] == 1 else SET))
    del raw
    timelines = [Intervals(o) for o in owners]
    del owners
    totals = {"GET": [0]*16, "SET": [0]*16}

    maintenance = [Maintenance(jobs) for jobs in slices]
    charged = {"GET": [0]*8, "SET": [0]*8}

    def discount(x, cost, spans):
        if not spans[2]:
            return (0,)*(len(CASES)+len(PHASES))
        a, b, owner = x[16] or x[5], x[6], x[4]
        op = "GET" if x[2] == 1 else "SET"
        times = partition(a, b, timelines[owner])
        phases = maintenance[owner].measure(a, b)
        delays = discounts(times)
        check(sum(phases) == delays[CASES.index("any_maintenance")], "maintenance coverage")
        for target, durations in ((totals[op], times), (charged[op], phases)):
            for i, n in enumerate(durations):
                target[i] += n
        return delays + phase_costs(phases)

    result = replay(folder, item, CASES+PHASES, discount)
    result.update(times=totals, phases=charged, observer_sha256=item["observer_sha256"])
    verify(item, result)
    return result


def verify(item, trial):
    verify_metrics(trial, item, CASES+PHASES, ())
    check(trial["observer_sha256"] == item["observer_sha256"] and
          set(trial["times"]) == set(trial["phases"]) == {"GET", "SET"}, "wrong owner activity")
    for op, times in trial["times"].items():
        q = item["queue"][op]
        check(len(times) == 16 and all(type(t) is int and t >= 0 for t in times)
              and sum(times) == q["queue"] and overlap(times, READS | SET) == q["active"]
              and times[MAINT] == sum(q["maintenance"])
              and overlap(times, SET) >= sum(q["publication"]), "unbalanced owner activity")
        phases = trial["phases"][op]
        check(len(phases) == 8 and sum(phases) == overlap(times, MAINT) and
              all(type(p) is int and p >= exclusive for p, exclusive in
                  zip(phases, q["maintenance"], strict=True)), "invalid maintenance exposure")
    tests = trial["scenarios"]
    baseline = tests["observed"]
    costs = discounts(trial["times"]["GET"])+phase_costs(trial["phases"]["GET"])
    for name, saved in zip(CASES+PHASES, costs, strict=True):
        t = tests[name]
        check(baseline["elapsed_ns"]-baseline["blocked_ns"]-saved == t["elapsed_ns"]-t["blocked_ns"],
              "GET service reduction disagrees with owner coverage")
        check(all(t[k] >= tests["no_queue"][k] for k in METRICS), "below queue-free replay")
    for name in PHASES:
        check(all(tests[name][k] >= tests["any_maintenance"][k] for k in METRICS),
              "phase cost exceeds maintenance")
    for a, b in (("later_alone", "reads_alone"), ("reads_alone", "any_read"),
                 ("writes_alone", "any_write"), ("maintenance_alone", "any_maintenance")):
        check(all(tests[a][k] >= tests[b][k] for k in METRICS), "nonmonotone coverage")


def schedule(items):
    cases = [i["row"]["case"] for i in items]
    check(cases in (wire_order("pcie-ahead"), wire_order("pcie-source")), "wrong owner schedule")
    trials = [(i, item) for i, item in enumerate(items, 1) if "trace" in item]
    check(len(trials) == 4, "missing traces")
    return trials


def report(items, results):
    traces = schedule(items)
    check(len(results) == len(traces), "missing activity totals")
    print("| Run | Waiting | Total s | Later GETs alone s | Other GETs alone s | SETs alone s | "
          "Maintenance alone s | Mixed s | Uncovered s |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for (i, item), trial in zip(traces, results, strict=True):
        verify(item, trial)
        for op in ("GET", "SET"):
            values = trial["times"][op]
            alone = (values[LATER], values[EARLIER]+values[READS], values[SET], values[MAINT])
            mixed = sum(values)-sum(alone)-values[0]
            cols = (sum(values), *alone, mixed, values[0])
            print(f"| {i} | {op} | " + " | ".join(f"{n/1e9:.3f}" for n in cols) + " |")
    print()
    print("| Run | Observed | Later GETs alone | GETs alone | SETs alone | Maintenance alone | "
          "Any GET | Any SET | Any maintenance | All owner waits removed |")
    print("|---:|" + "---:|"*len(CASES))
    for (i, _), trial in zip(traces, results, strict=True):
        values = [trial["scenarios"][k]["p99_ns"]/1e6 for k in CASES]
        print(f"| {i} | " + " | ".join(f"{n:.3f}" for n in values) + " |")

    print()
    print("| Run | Source reads | Read drain | Staging | Publication | All expiry |")
    print("|---:|---:|---:|---:|---:|---:|")
    for (i, _), trial in zip(traces, results, strict=True):
        costs = [phase_costs(trial["phases"][op]) for op in ("GET", "SET")]
        cols = [f'{(g+s)/1e9:.3f} / {trial["scenarios"][name]["p99_ns"]/1e6:.3f}'
                for name, g, s in zip(PHASES, *costs, strict=True)]
        print(f"| {i} | " + " | ".join(cols) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recordings", type=Path)
    mode.add_argument("--exposure", type=Path)
    args = cli.parse_args()
    items = read(args.results)
    if args.recordings:
        for _, item in schedule(items):
            print(json.dumps(collect(args.recordings, item), separators=(",", ":")), flush=True)
    else:
        report(items, read(args.exposure))
