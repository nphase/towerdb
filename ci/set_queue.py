# SPDX-License-Identifier: BUSL-1.1
"""Attribute later GETs' socket waits to the native callbacks of earlier SETs."""
from bisect import bisect_right
import gzip
from hashlib import sha256
import json
from pathlib import Path
import re
import sys

from durable_report import check
from lane_replay import Lane
import live_stages
import live_stalls
from owner_watch import EVENT, NS, PUBLICATION_LIMIT
from reclaim_reads_report import cleaning_plan
from route_report import STAGES as PHASES
from set_commands import STAGES, summarize
from stream_check import TARGET_NS, verify


class Publications:
    def __init__(self, path, expected):
        n = sum(expected["stages"][k]["count"] for k in STAGES)
        check(0 < n <= PUBLICATION_LIMIT and path.stat().st_size == EVENT.size*n, "command file size")
        raw = path.read_bytes()
        result, _ = summarize(EVENT.iter_unpack(raw), interrupted=False)
        check(dict(result, sha256=sha256(raw).hexdigest()) == expected, "mismatched commands")
        self.ends, self.groups, self.used = [], [], {}
        group = []
        for event in EVENT.iter_unpack(raw):
            group.append(event)
            if len(group) >= 2 and group[-2][0] == ord("D"):
                self.ends.append(event[2])
                self.groups.append(group)
                group = []
        check(not group, "unfinished publication")
        self.overlap = {}

    def charge(self, waits, start, left, right, *, tail=False):
        """Intersect owner queue time with disjoint commands, before knowing all SET groups."""
        i = bisect_right(self.ends, start+left)
        while i < len(self.ends) and self.groups[i][0][1] < start+right:
            for k, a, b, gap in intervals(self.groups[i]):
                a, b = max(a-start, left), min(b-start, right)
                if a < b:
                    charge = waits.through(b) - waits.through(a)
                    if charge:
                        key = (i, k, gap < 50000, tail)
                        self.overlap[key] = self.overlap.get(key, 0) + charge
            i += 1

    def match(self, row):
        stamps = row[8:12]
        data, first, descriptor, ready = stamps
        i = bisect_right(self.ends, ready)-1
        check(i >= 0, "missing publication")
        group = self.groups[i]
        f, d, z = (event[2] for event in group[-3:])
        check(len(group) > 3 and row[5] <= group[0][1] and group[-4][2] <= data <= f <= first
              <= d <= descriptor <= z <= ready, "request outside publication")
        old, count = self.used.get(i, (stamps, 0))
        check(stamps == old and count < 8, "wrong publication group")
        self.used[i] = stamps, count+1
        return group


def intervals(group):
    # A group can have several payload writes or none before its last three commands.
    for i, (_, a, b, _, _, gap) in enumerate(group):
        yield STAGES[max(0, i-len(group)+4)], a, b, gap


def overlaps(owners, *, tail=False):
    result = {k: dict(frequent=0, commands=dict.fromkeys(STAGES, 0)) for k in ("set", "background")}
    for owner in owners:
        for (index, stage, tight, slow), ns in owner.overlap.items():
            if slow != tail:
                continue
            bucket = result["set" if index in owner.used else "background"]
            bucket["commands"][stage] += ns
            if tight:
                bucket["frequent"] += ns
    return result


def empty():
    return dict(wait=0, reads=0, writes=0, frequent=0, commands=dict.fromkeys(STAGES, 0),
                phases={k: dict.fromkeys((*PHASES[1:], "probe"), 0) for k in ("reads", "writes")})


class Replay:
    """Reschedule each lane after shortening one measured stage of service."""
    cases = ("actual", "half_set_queue", "set_queue", "set_publication", "set_service", "both_queues")

    def __init__(self):
        self.lanes = [Lane(self.cases) for _ in range(20)]
        self.gets = {k: [] for k in (*self.cases, "no_prior")}

    def observe(self, lane, due, begin, end, write, queue, publication):
        service = end - begin
        check(0 <= queue and 0 <= publication and queue + publication <= service
              and (write or not publication), "overlapping owner stages")
        client = self.lanes[lane]
        check(begin == max(due, client.ready[0]), "broken client chain")
        waiting = queue if write else 0
        reductions = (0, waiting//2, waiting, publication, service if write else 0, queue)
        # Include the residual dispatch cost in service. Only the
        # extreme set_service case discounts it with the round trip.
        replies = client.advance_by(due, begin, end, reductions)
        if not write:
            for label, (elapsed, _) in zip(self.cases, replies, strict=True):
                self.gets[label].append(elapsed)
            self.gets["no_prior"].append(service)

    def report(self):
        result = {}
        for label, times in self.gets.items():
            times.sort()
            n = len(times)
            result[label] = dict(p99_ns=times[n-1-n//100], late=sum(t >= TARGET_NS for t in times),
                                 slow=sum(t >= 47_000_000 for t in times))
        return result


def check_replay(replay, stream, tail):
    check(set(replay) == {*Replay.cases, "no_prior"}, "missing queue replay")
    actual = replay["actual"]
    n = 17*stream["commands"]//20
    # The stream reports the high edge of its ten-bit histogram bin,
    # clipped to the maximum. The trace has the exact order statistic.
    exact = actual["p99_ns"]
    high = exact | ((1 << max(0, exact.bit_length()-10))-1)
    check(actual["late"] == stream["late_gets"] and actual["slow"] == tail["gets"]
          and exact <= stream["get_p99_ns"] <= high, "replay differs from client")
    for result in replay.values():
        check(set(result) == {"late", "slow", "p99_ns"} and
              all(type(v) is int and v >= 0 for v in result.values())
              and result["slow"] <= result["late"] <= n and
              (result["late"] > n//100) == (result["p99_ns"] >= TARGET_NS) and
              (result["slow"] > n//100) == (result["p99_ns"] >= 47_000_000), "invalid replay")
    # Removing a superset of intervals can only move replies earlier.
    for chain in (("actual", "half_set_queue", "set_queue", "set_service", "no_prior"),
                  ("actual", "set_publication", "set_service"),
                  ("set_queue", "both_queues")):
        for before, after in zip(chain, chain[1:]):
            check(all(replay[after][k] <= replay[before][k] for k in actual), "impossible replay order")


def queue_distribution(samples):
    samples.sort()
    n = len(samples)
    return dict(count=n, total_ns=sum(samples), p50_ns=samples[(n-1)//2], p99_ns=samples[n-1-n//100],
                max_ns=samples[-1], late=sum(ns >= 250_000 for ns in samples))


def analyze(folder):
    stream = verify(folder/"stream.txt", deadlines=True, timing=True)
    count, plan = stream["commands"], stream["live"]
    check(0 < count <= 262144 and plan["owners"] == 4, "unexpected schedule")
    rate = count//stream["seconds"]
    with gzip.open(folder/"requests.bin.gz", "rb") as f:
        requests = f.read(live_stages.REQUEST.size*count + 1)
    with gzip.open(folder/"client.bin.gz", "rb") as f:
        raw = f.read(8+live_stalls.ROW.size*count + 1)
    with gzip.open(folder/"owners.json.gz", "rt") as f:
        watch = json.load(f)
    queues = live_stalls.summarize(folder/"stream.txt", raw, watch)["groups"]
    start, = live_stalls.ORIGIN.unpack_from(raw)
    receipt = json.loads((folder/"verified.json").read_text())
    logs = receipt["commands"]
    pubs = [Publications(folder/f"commands-{i}.bin", log) for i, log in enumerate(logs)]
    due_times = [[] for _ in range(20)]
    slow = [[] for _ in range(20)]
    for slot, (_, end, _, _) in enumerate(live_stalls.ROW.iter_unpack(memoryview(raw)[8:])):
        block, lane = divmod(slot, 20)
        if (lane+block) % 20 not in (0, 7, 14):
            due = slot*NS//rate
            due_times[lane].append(due)
            if end-due >= 47_000_000:
                slow[lane].append(due)
    lanes = [(live_stages.Waits(a), live_stages.Waits(b)) for a, b in zip(due_times, slow)]
    last, output = [0]*20, [0]*20
    client = live_stalls.ROW.iter_unpack(memoryview(raw)[8:])
    totals, heads = empty(), empty()
    delays = dict(reads=[], writes=[]) if "priority" in receipt else None
    replay = Replay() if delays is not None else None
    tail = dict(gets=0, queued=0, slow_rtt=0, blocked_ns=0, elapsed_ns=0, owner_ns=0,
                commands=dict.fromkeys(STAGES, 0), accounted_ns=0)
    for slot, (row, (sent, end, _, _)) in enumerate(zip(live_stages.ordered(requests, plan), client, strict=True)):
        lane, due = slot%20, slot*NS//rate
        check(row[5] >= output[lane], "out of order socket admission")
        output[lane] = row[12]
        waits, long = lanes[lane]
        waits.advance(due)
        long.advance(due)
        cursor = begin = max(last[lane], due)
        head = begin == due and slot+20 < count and end > (slot+20)*NS//rate
        write = row[2] == 2
        op = "writes" if write else "reads"
        if delays is not None:
            # Include zero-duration waits, including SETs that share a
            # publication. Local requests skip the cross-owner inbox.
            waiting = row[6] - (row[16] or row[5])
            delays[op].append(waiting)
            replay.observe(lane, due, begin, end, write, waiting, row[11]-row[7] if write else 0)
        if not write and end-due >= 47_000_000:
            tail["gets"] += 1
            tail["blocked_ns"] += begin-due
            tail["elapsed_ns"] += end-due
            tail["queued"] += 5*(begin-due) >= 4*(end-due)
            tail["slow_rtt"] += end-sent >= 47_000_000
        # Independently integrate just the waits of GETs with at least 47 ms elapsed.
        long_ns = long.through(end) - long.through(begin)
        tail["accounted_ns"] += long_ns
        ns = 0
        for phase, a, b in live_stages.spans(row, due, sent, end, start, last[lane]):
            check(cursor == a <= b <= end, "stage discontinuity")
            part = waits.through(b) - waits.through(a)
            ns += part
            if phase == "queue" and part:
                pubs[row[4]].charge(waits, start, a, b)
                if long_ns:
                    tail["owner_ns"] += long.through(b) - long.through(a)
                    pubs[row[4]].charge(long, start, a, b, tail=True)
            totals["phases"][op][phase] += part
            if head:
                heads["phases"][op][phase] += part
            cursor = b
        check(cursor == end, "incomplete response")
        last[lane] = end
        events = pubs[row[4]].match(row) if write else ()
        if long_ns:
            for k, a, b, _ in intervals(events):
                tail["commands"][k] += long.through(b-start) - long.through(a-start)
        for stats in ((totals, heads) if head else (totals,)):
            stats["wait"] += ns
            stats[op] += ns
            for k, a, b, gap in intervals(events):
                amount = waits.through(b-start) - waits.through(a-start)
                stats["commands"][k] += amount
                if gap < 50000:
                    stats["frequent"] += amount
    tail["overlap"] = overlaps(pubs, tail=True)
    result = dict(trial=folder.name, digest=stream["digest"], requests=sha256(requests).hexdigest(),
                  client=sha256(raw).hexdigest(), commands=[s["sha256"] for s in logs],
                  groups=[len(p.used) for p in pubs], queues=queues["all"], sets=queues["sets"],
                  heads=heads, totals=totals, tail=tail, overlap=overlaps(pubs))
    if delays is not None:
        result["replay"] = replay.report()
        result["owner_queue"] = {k: queue_distribution(v) for k, v in delays.items()}
    validate(result, stream, receipt)
    return result


def validate(row, stream, receipt):
    logs = receipt["commands"]
    check(row["digest"] == stream["digest"] and
          all(re.fullmatch("[0-9a-f]{64}", row[k]) for k in ("requests", "client"))
          and row["commands"] == [s["sha256"] for s in logs], "trace mismatch")
    writes = 3*stream["commands"]//20
    groups = row["groups"]
    check(len(logs) == len(groups) == 4 and sum(groups) <= writes <= 8*sum(groups)
          and all(0 <= n <= log["stages"]["final_flush"]["count"] for n, log in zip(groups, logs)),
          "invalid SET groups")
    check(("owner_queue" in row) == ("priority" in receipt), "missing or unexpected owner timing")
    check(("replay" in row) == ("priority" in receipt), "missing or unexpected replay")
    if "priority" in receipt:
        check_replay(row["replay"], stream, row["tail"])
        check(groups == receipt["priority"]["commits"], "wrong number of matched SET groups")
        for op, count in (("writes", writes), ("reads", stream["commands"]-writes)):
            d = row["owner_queue"][op]
            p50, p99, peak, late = (d[k] for k in ("p50_ns", "p99_ns", "max_ns", "late"))
            check(all(type(n) is int and n >= 0 for n in d.values()) and d["count"] == count
                  and p50 <= p99 <= peak and max(peak, 250_000*late) <= d["total_ns"] <= count*peak
                  and late <= count and (peak >= 250_000) == bool(late)
                  and (p50 >= 250_000) == (late > count//2)
                  and (p99 >= 250_000) == (late > count//100), "inconsistent owner timing")
    owners = cleaning_plan(stream["live"], receipt["load"]["routing"], stream["commands"]//stream["seconds"])["owners"]
    for i, owner in enumerate(owners):
        total = logs[i]["stages"]["final_flush"]["count"]
        cleaned = receipt["settlement"]["quiet"][i]["ring_async_commits"]
        check(groups[i] <= owner["sets"] <= 8*groups[i] and
              0 <= total - cleaned - groups[i] <= owner["ttls"], "missing or surplus owner commits")
    q, s = row["queues"], row["sets"]
    head, total = row["heads"], row["totals"]
    tail = row["tail"]
    check(0 <= tail["queued"] <= tail["gets"] <= stream["late_gets"] and
          0 <= tail["slow_rtt"] <= tail["gets"], "invalid long GETs")
    t = stream["timing"]
    check(q["reads"] == t["after_get"]+t["after_set"] and
          total["wait"] == q["blocked_ns"] == t["blocked_ns"] and
          head["wait"] == q["head_ns"] and head["writes"] == s["head_ns"]
          and s["heads"] <= min(writes, q["heads"]) and
          0 <= s["head_ns"] <= s["blocked_ns"] <= q["blocked_ns"]-head["reads"]
          and all(0 <= s[k] <= q[k] for k in q), "unbalanced queues")
    for x in (head, total):
        for op in ("reads", "writes"):
            phases = x["phases"][op]
            check(set(phases) == set((*PHASES[1:], "probe")) and sum(phases.values()) == x[op]
                  and all(0 <= v <= total["phases"][op][k] for k, v in phases.items()), "bad stages")
        stages = x["commands"]
        check(set(stages) == set(STAGES) and all(0 <= stages[k] <= total["commands"][k] for k in STAGES)
              and 0 <= x["frequent"] <= sum(stages.values()) <= x["writes"] <= total["writes"]
              and 0 <= x["reads"] <= total["reads"] and x["reads"] + x["writes"] == x["wait"],
              "overlapping waits")
    queued = sum(v["queue"] for v in total["phases"].values())
    check(tail["blocked_ns"] == tail["accounted_ns"] <= min(tail["elapsed_ns"], total["wait"])
          and tail["elapsed_ns"] >= 47_000_000 * tail["gets"]
          and 0 <= tail["owner_ns"] <= queued and set(tail["commands"]) == set(STAGES)
          and all(0 <= tail["commands"][k] <= total["commands"][k] for k in STAGES)
          and tail["owner_ns"] + sum(tail["commands"].values()) <= tail["blocked_ns"],
          "unbalanced long GET wait")
    for overlap, limit in ((row["overlap"], queued), (tail["overlap"], tail["owner_ns"])):
        check(set(overlap) == {"set", "background"}, "missing queue classification")
        for group, x in overlap.items():
            stages = x["commands"]
            check(set(stages) == set(STAGES) and
                  all(0 <= stages[k] <= row["overlap"][group]["commands"][k] for k in STAGES)
                  and 0 <= x["frequent"] <= sum(stages.values()), "invalid owner queue overlap")
        check(sum(sum(x["commands"].values()) for x in overlap.values()) <= limit,
              "commands overcount owner queue time")
    check(head["frequent"] <= total["frequent"] and
          sum(total["commands"].values()) - sum(head["commands"].values()) <= total["writes"]-head["writes"],
          "invalid head subset")


def tables(rows):
    yield "| Trial | SET groups | Queues | SET heads | Waiting GETs | Wait behind SET-led queues | Directly behind first reply | Directly behind first SET |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        q, s = r["queues"], r["sets"]
        ns = q["blocked_ns"] or 1
        yield (f"| {r['trial']} | {sum(r['groups']):,} | {q['heads']:,} | {s['heads']:,} | "
               f"{q['reads']:,} | {s['blocked_ns']/ns:.2%} | {q['head_ns']/ns:.2%} | {s['head_ns']/ns:.2%} |")
    yield ""
    yield "| Trial | Earlier replies | GET | SET outside commands | Payload | First flush | Descriptor | Final flush | All commands | With gaps <50 µs |"
    yield "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        for key in ("heads", "totals"):
            x, ns = r[key], r["totals"]["wait"] or 1
            commands = [x["commands"][k] for k in STAGES]
            amounts = [x["reads"], x["writes"]-sum(commands), *commands, sum(commands), x["frequent"]]
            yield (f"| {r['trial']} | {'First' if key == 'heads' else 'All'} | " +
                   " | ".join(f"{n/ns:.3%}" for n in amounts) + " |")
    yield ""
    yield "| Trial | Earlier operation | Dispatch | Until admission | Handoffs | Owner queue | Prepare and probe | Data through ready | Send and receive |"
    yield "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        x = r["totals"]
        for op, label in (("reads", "GET"), ("writes", "SET")):
            p = x["phases"][op]
            parts = [p["pacing"], p["admit"], p["post"]+p["inbox"]+p["release"]+p["return"],
                     p["queue"], p["prepare"]+p["probe"],
                     p["data"]+p["flush"]+p["descriptor"]+p["final_flush"]+p["decode"],
                     p["send"]+p["client"]]
            check(sum(parts) == x[op], "missing stage")
            yield (f"| {r['trial']} | {label} | " +
                   " | ".join(f"{n/(x['wait'] or 1):.2%}" for n in parts) + " |")
    yield ""
    yield "| Trial | During owner queue | Payload | First flush | Descriptor | Final flush | All commands | With gaps <50 µs |"
    yield "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        queued = sum(v["queue"] for v in r["totals"]["phases"].values())
        for op, label in (("set", "Other SET"), ("background", "Background")):
            x = r["overlap"][op]
            parts = [x["commands"][k] for k in STAGES]
            yield (f"| {r['trial']} | {label} | " +
                   " | ".join(f"{n/(queued or 1):.2%}" for n in (*parts, sum(parts), x["frequent"])) + " |")
    yield ""
    yield "| Trial | GETs ≥47 ms | ≥80% behind earlier replies | Round trip ≥47 ms |"
    yield "| --- | ---: | ---: | ---: |"
    for r in rows:
        t = r["tail"]
        yield f"| {r['trial']} | {t['gets']:,} | {t['queued']:,} | {t['slow_rtt']:,} |"


    yield ""
    yield "| Trial | Behind replies / elapsed | Owner queue | Own SET commands | Other SET in owner queue | Background in owner queue | Descriptor alone across all three |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        t = r["tail"]
        ns = t["blocked_ns"] or 1
        groups = [t["commands"], t["overlap"]["set"]["commands"], t["overlap"]["background"]["commands"]]
        values = [t["owner_ns"], *(sum(g.values()) for g in groups), sum(g["descriptor"] for g in groups)]
        yield (f"| {r['trial']} | {t['blocked_ns']/(t['elapsed_ns'] or 1):.2%} | " +
               " | ".join(f"{n/ns:.2%}" for n in values) + " |")


if __name__ == "__main__":
    for folder in map(Path, sys.argv[1:]):
        print(json.dumps(analyze(folder), sort_keys=True), flush=True)
