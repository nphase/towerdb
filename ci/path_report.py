# SPDX-License-Identifier: BUSL-1.1
"""Join maximum-record request, routing and reclamation traces on loopback."""
import argparse
from bisect import bisect_right
from collections import Counter
import json
import sys
from pathlib import Path

from durable_report import check
from fill_report import read
from pressure_report import overlap
from reclaim_report import PHASES, TARGET, owner_slices, time_in
from route_report import routes, stages, STAGES
from stall_report import parse
from wide_report import QUEUED_SUITES, READ_SUITES, order, report as wide_report, validate as wide_validate


def publications(writes):
    # A group has one submission interval but distinct issue times. Count
    # every follower once for latency and the interval just once for overlap.
    result = []
    for a, end in sorted(writes):
        if result and result[-1][1] == end:
            continue
        check(not result or result[-1][1] <= a, "concurrent foreground writers")
        result.append((a, end))
    return result


WRITE_PHASES = ("prepare", "data", "flush", "descriptor", "final")
ARRIVALS = ("queued", "preparing", "publishing")


def write_delays(writes, waits):
    """Split late read queue time by foreground phase and entry into the queue."""
    groups = []
    for stamps in sorted(writes):
        check(len(stamps) == 6 and list(stamps) == sorted(stamps), "write clock order")
        if groups and groups[-1][-1] == stamps[-1]:
            # The leader's submit timestamp comes first. Followers have the
            # same completions, but their submission timestamps can differ.
            leader = groups[-1]
            check(stamps[0] <= leader[1] <= stamps[1] and leader[2:] == stamps[2:],
                  "inconsistent publication group")
            continue
        check(not groups or groups[-1][-1] <= stamps[0], "overlapping groups")
        groups.append(stamps)
    ends = [g[-1] for g in groups]
    matrix = {key: dict.fromkeys(WRITE_PHASES, 0) for key in ARRIVALS}
    for begin, end in waits:
        check(begin <= end, "reversed queue interval")
        i = bisect_right(ends, begin)
        while i < len(groups) and groups[i][0] < end:
            g = groups[i]
            bucket = "queued" if begin < g[0] else "preparing" if begin < g[1] else "publishing"
            for phase, a, b in zip(WRITE_PHASES, g, g[1:]):
                matrix[bucket][phase] += max(0, min(end, b) - max(begin, a))
            i += 1
    return matrix


def inspect(client, server, row):
    rows, bad, stats = parse(client, server, grouped=True, capacity=True)
    check(not bad and all(stats[k] == row[k] for k in stats), "unmatched counters")
    starts = [int(s.split()[1]) for s in client.splitlines() if s.startswith("LOOPBACK_START ")]
    check(len(starts) == 1 and starts[0] > 0, "missing local time origin")
    base = starts[0]
    info, stride = row["info"], stats["plan"]["clients"]
    n = info["shards"]
    paths, gaps, _, stalls, work, _, _ = routes(server, n)
    check(len(paths) == len(rows), "route count")
    failures = {}
    for line in server.splitlines():
        if line.startswith("FULL "):
            lane, seq, free, copying = map(int, line.split()[1:])
            check((lane, seq) not in failures and copying in (0, 1), "invalid storage refusal")
            failures[lane, seq] = (free, copying)
    slices = [[] for _ in range(n)]
    completions = [[] for _ in range(n)]
    for owner, epoch, extra, retired, written, wall, cpu in owner_slices(server, n, True):
        slices[owner].append((epoch, written, wall))
        completions[owner].append((wall[-1], extra, retired, written))
    cleaning = [overlap([(w[0], w[-1]) for _, _, w in group]) for group in slices]
    account = [dict(gets=0, sets=0, refused=0, remote=0, late=0, queue_ns=0) for _ in range(n)]
    waiting, writes = ([[] for _ in range(n)] for _ in range(2))
    lanes = [dict(origin=None, first=None, later=None, peak=None, peak_ns=0) for _ in range(stride)]
    chains = [None] * stride
    totals = {k: Counter(dict.fromkeys(STAGES, 0)) for k in ("late", "later", "unblocked")}
    counts = Counter(dict.fromkeys(totals, 0))
    late_remote = blocked = after_set = 0

    def event(r, path, split):
        origin, owner, posted, dequeued, released, received = path
        return dict(seq=r.seq, op=r.op, owner=owner, ns=split,
                    queue_clean=cleaning[owner](dequeued or r.admitted, r.issued),
                    inbox_gap=gaps[owner](posted, dequeued), return_gap=gaps[origin](released, received))

    for i, r in enumerate(rows):
        path = paths.get((r.lane, r.seq))
        check(path is not None, "missing request route")
        origin, owner = path[:2]
        lane, item = lanes[r.lane-1], account[owner]
        if r.seq == 0:
            lane["origin"] = origin
        check(lane["origin"] == origin, "connection changed owner")
        item["remote"] += origin != owner
        previous = rows[i-stride].finish if r.seq else 0
        split = dict(zip(STAGES, stages(r, path, base, previous)))
        if r.op == "GET":
            item["gets"] += 1
        elif r.op == "SET":
            writes[owner].append((r.issued, r.submitted, r.data, r.flush, r.descriptor, r.ready))
            item["sets"] += 1
        else:
            item["refused"] += 1
            check((r.lane, r.seq) in failures, "missing refusal")
            free, copying = failures.pop((r.lane, r.seq))
            stops = completions[owner]
            index = bisect_right(stops, (r.issued, 17))
            check(index > 0, "storage refusal before cleaning")
            finished, extra, retired, written = stops[index - 1]
            item.setdefault("failures", []).append(dict(
                lane=r.lane, seq=r.seq, free=free, copying=copying,
                extra=extra, retired=retired, written=written,
                after_slice_ns=r.issued-finished, ns=split))
        if r.op == "GET" and r.finish-r.scheduled >= TARGET:
            late_remote += origin != owner
            item["late"] += 1
            item["queue_ns"] += split["queue"]
            waiting[owner].append((path[3] or r.admitted, r.issued))
            if split["blocked"]:
                blocked += 1
                after_set += rows[i-stride].op != "GET"
            for group, keep in (("late", True), ("later", r.scheduled >= 10**9),
                                ("unblocked", not split["blocked"])):
                if keep:
                    totals[group].update(split)
                    counts[group] += 1
            if lane["first"] is None:
                lane["first"] = event(r, path, split)
            if r.scheduled >= 10**9 and lane["later"] is None:
                lane["later"] = event(r, path, split)
        # Walk each continuous backlog from its start. The request that
        # first blocked the lane may precede the largest wait by many SETs.
        if i+stride < len(rows) and r.finish > rows[i+stride].scheduled:
            if previous <= r.scheduled:
                chains[r.lane-1] = event(r, path, split)
            delay = r.finish-rows[i+stride].scheduled
            if delay > lane["peak_ns"]:
                lane.update(peak_ns=delay, peak=chains[r.lane-1])

    check(not failures, "unexpected capacity records")
    last_finish = base + max(r.finish for r in rows)
    for owner, item in enumerate(account):
        meta = info["owners"][owner]
        intervals = publications((g[0], g[-1]) for g in writes[owner])
        if row["case"].startswith(("hold-", "issued-")):
            item["write_delays"] = write_delays(writes[owner], waiting[owner])
        queued = time_in(waiting[owner])
        item.update(groups=len(intervals), write_ns=sum(queued(a, b) for a, b in intervals),
                    phases=Counter(dict.fromkeys(PHASES, 0)), gap_ns=sum(gaps[owner](a, b)
                                    for a, b in waiting[owner]), moved=0, slices=0)
        index = 0
        for epoch, moved, wall in slices[owner]:
            if item["slices"] == meta["ring_async_commits"]:
                # Markers and shutdown may cause further maintenance after INFO.
                check(wall[0] >= last_finish, "unexpected extra cleaning")
                break
            while index < len(intervals) and intervals[index][1] <= wall[0]:
                index += 1
            check(index == len(intervals) or intervals[index][0] >= wall[-1],
                  "cleaning and foreground writes overlap")
            item["slices"] += 1
            item["moved"] += moved
            check(epoch == 1 + meta["keys"] + index + item["slices"], "owner generation")
            labels = PHASES[:4] + ("data",)*(len(wall)-8) + PHASES[5:]
            for stage, a, b in zip(labels, wall, wall[1:]):
                item["phases"][stage] += queued(a, b)
        check(sum(item["phases"].values()) == sum(cleaning[owner](a, b) for a, b in waiting[owner]),
              "cleaning overlap total")
    return dict(lanes=lanes, owners=account, totals=totals, counts=counts, blocked=blocked,
                after_set=after_set, late_remote=late_remote, gaps=stalls, maintenance=work)


def load(path):
    row = read(path)
    wide_validate(row)
    if "-trace-" in path.name or path.name.startswith(("resume-", "hold-", "issued-")):
        print("Joining", path.name, file=sys.stderr, flush=True)
        row["trace"] = inspect((path/"client").read_text(), (path/"server").read_text(), row)
    else:
        check(not (path/"server").exists() and "CLIENT " not in (path/"client").read_text(),
              "trace in control")
    return row


def validate(row):
    wide_validate(row)
    trace = row.get("trace")
    check((trace is not None) == (row["exit"] == 0), "mismatched trace and shutdown")
    if trace is None:
        return
    owners, lanes, counts = trace["owners"], trace["lanes"], trace["counts"]
    check(len(owners) == 4 and len(lanes) == 16 and trace["gaps"] >= 0 and
          trace["maintenance"] > 0, "missing participants")
    n = counts["late"]
    check(0 <= counts["later"] <= n <= row["GET"]["samples"] and
          0 <= trace["after_set"] <= trace["blocked"] == n-counts["unblocked"] <= n and
          0 <= trace["late_remote"] <= n and 0 <= counts["unblocked"] <= n, "late GET counts")
    all_ns = trace["totals"]["late"]
    check(set(trace["totals"]) == set(counts) == {"late", "later", "unblocked"} and
          trace["totals"]["unblocked"]["blocked"] == 0 and
          all_ns["blocked"] <= row["DISPATCH"]["blocked_ns"] and
          sum(all_ns.values()) <= row["GET_SUM"]["elapsed_ns"], "client totals")
    for group, totals in trace["totals"].items():
        check(set(totals) == set(STAGES) and all(0 <= v <= all_ns[k] for k, v in totals.items())
              and sum(totals.values()) >= counts[group]*TARGET, "stage totals")
    check(sum(o["late"] for o in owners) == n and
          sum(o["queue_ns"] for o in owners) == all_ns["queue"], "owner queue totals")
    for item, o in zip(owners, row["info"]["owners"]):
        check(item["gets"] == o["async_gets"] + o["ring_inline_gets"] and
              item["refused"] == o["storage_refusals"] and
              item["groups"] == o["async_commits"]-o["keys"] == item["sets"]-o["joined_sets"]
              and 0 <= item["late"] <= item["gets"] and
              0 <= item["remote"] <= o["forwarded"] and
              o["forwarded"]-item["remote"] in (0, o["keys"]), "route or publication counts")
        check(item["slices"] == o["ring_async_commits"] and
              item["moved"] == 3*o["ring_async_extents"] and set(item["phases"]) == set(PHASES)
              and min(item["phases"].values()) >= 0 and
              0 <= item["write_ns"] <= item["queue_ns"]-sum(item["phases"].values())
              and 0 <= item["gap_ns"] <= item["queue_ns"], "queue overlap")
        failures = item.get("failures", [])
        check(len(failures) == item["refused"], "refusal detail count")
        for f in failures:
            check(1 <= f["lane"] <= len(lanes) and 0 <= f["seq"] < 12000 and
                  0 <= f["free"] < 18 and f["copying"] in (0, 1) and 0 <= f["extra"] <= 16 and
                  0 <= f["written"] <= f["retired"] <= 12 and f["after_slice_ns"] >= 0 and
                  set(f["ns"]) == set(STAGES) and min(f["ns"].values()) >= 0 and
                  not any(f["ns"][k] for k in ("data", "flush", "descriptor", "final_flush")),
                  "refused publication")
        if row["case"].startswith(("hold-", "issued-")):
            matrix = item.get("write_delays", {})
            check(set(matrix) == set(ARRIVALS) and all(set(values) == set(WRITE_PHASES)
                  and min(values.values()) >= 0 for values in matrix.values())
                  and matrix["publishing"]["prepare"] == 0
                  and sum(sum(values.values()) for values in matrix.values()) == item["write_ns"],
                  "foreground phase totals")
    check(sum(o["forwarded"] == item["remote"] for item, o in
              zip(owners, row["info"]["owners"])) == 1, "preload socket")
    for lane in lanes:
        check(0 <= lane["origin"] < 4 and lane["peak_ns"] >= 0 and
              bool(lane["peak_ns"]) == bool(lane["peak"]), "lane history")
        for kind in ("first", "later", "peak"):
            sample = lane[kind]
            if sample is None:
                continue
            ns = sample["ns"]
            check(set(ns) == set(STAGES) and min(ns.values()) >= 0 and
                  0 <= sample["seq"] < 12000 and 0 <= sample["owner"] < 4 and
                  0 <= sample["queue_clean"] <= ns["queue"] and
                  0 <= sample["inbox_gap"] <= ns["inbox"] and
                  0 <= sample["return_gap"] <= ns["return"], "event duration")
            if lane["origin"] == sample["owner"]:
                check(not any(ns[k] for k in ("inbox", "post", "return", "release")), "local transfer")
            if kind == "peak":
                check(ns["blocked"] == 0 and sum(ns.values()) > 500000 and
                      sample["op"] in ("GET", "SET", "REFUSED"), "chain onset")
            else:
                check(sum(ns.values()) >= TARGET and sample["op"] == "GET", "late GET")
        if lane["later"]:
            check(lane["first"] and lane["later"]["seq"] >= max(2000, lane["first"]["seq"]),
                  "post-start event")


def label(r):
    return r["case"].split("-4-")[1]


def report(suite, rows):
    for row in rows:
        validate(row)
    wide_report(suite, rows)
    traced = [r for r in rows if "trace" in r]
    if suite in READ_SUITES:
        print()
        queued = suite in QUEUED_SUITES
        extra = " Queued during commit |" if queued else ""
        print("| Case | Resumed GETs | GETs completed during cleaning | Inline GETs | Before cleaning |" + extra)
        print("|---|" + "---:|" * (4 + queued))
        for r in rows:
            owners = r["info"]["owners"]
            extra = f" {sum(o.get('ring_queued_commit_gets', 0) for o in owners):,} |" if queued else ""
            print(f"| {label(r)} | {sum(o.get('ring_resumed_gets', 0) for o in owners):,} | "
                  f"{sum(o['ring_gets_completed'] for o in owners):,} | "
                  f"{sum(o['ring_inline_gets'] for o in owners):,} | "
                  f"{sum(o.get('ring_before_clean_gets', 0) for o in owners):,} |{extra}")
    if not traced:
        return
    print()
    print("| Case | Late GETs | Blocked | After SET | First client delay | Later owner queue | "
          "Peak starts with SET |")
    print("|---|" + "---:|"*6)
    for r in traced:
        t = r["trace"]
        def leading(kind, keys):
            events = (lane[kind] for lane in t["lanes"])
            return sum(max(e["ns"], key=e["ns"].get) in keys for e in events if e)
        starts = sum(lane["peak"]["op"] == "SET" for lane in t["lanes"] if lane["peak"])
        print(f"| {label(r)} | {t['counts']['late']:,} | {t['blocked']:,} | {t['after_set']:,} | "
              f"{leading('first', ('blocked', 'pacing'))} | {leading('later', ('queue',))} | {starts} |")
    print()
    print("| Case | Waiting for reply | Other dispatch | Transfers | Queue | Queue ms | "
          "Cleaning | Foreground SET | Other queue |")
    print("|---|" + "---:|"*8)
    for r in traced:
        t = r["trace"]
        ns = t["totals"]["late"]
        total = sum(ns.values()) or 1
        transfer = sum(ns[k] for k in ("post", "inbox", "release", "return"))
        cleaner = sum(sum(o["phases"].values()) for o in t["owners"])
        writes = sum(o["write_ns"] for o in t["owners"])
        queue = ns["queue"] or 1
        print(f"| {label(r)} | {ns['blocked']/total:.1%} | {ns['pacing']/total:.1%} | "
              f"{transfer/total:.1%} | {ns['queue']/total:.1%} | {ns['queue']/1e6:,.1f} | "
              f"{cleaner/queue:.1%} | {writes/queue:.1%} | {(ns['queue']-cleaner-writes)/queue:.1%} |")

    if suite in ("hold", "issued"):
        print()
        print("| Case | SET overlap ms | Prepare | Data | First flush | Descriptor | Final flush | "
              "Already queued | During prepare | During publication |")
        print("|---|" + "---:|"*9)
        for r in traced:
            owners = r["trace"]["owners"]
            total = sum(o["write_ns"] for o in owners)
            by_phase, by_entry = Counter(), Counter()
            for o in owners:
                for key, phases in o["write_delays"].items():
                    by_entry[key] += sum(phases.values())
                    by_phase.update(phases)
            values = [by_phase[k] for k in WRITE_PHASES] + [by_entry[k] for k in ARRIVALS]
            print(f"| {label(r)} | {total/1e6:,.1f} | " +
                  " | ".join(f"{n / (total or 1):.1%}" for n in values) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("suite", choices=("path", *READ_SUITES))
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([load(args.input / name) for name in order(args.suite)] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(args.suite, rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
