# SPDX-License-Identifier: BUSL-1.1
"""Match every injected descriptor to the publishing command and to its durable completion."""
import argparse
from array import array
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from cleanup_pulses import backlog, verify_backlog
from cycle_ledger import layout, requests
from cycle_report import class_order, timeline_order
from descriptor_pulses import (CLASSES_SIZE, CLASS_CAPACITY, LENGTH, PUBLICATION, PULSE, SLOTS, TIMING,
                               ROUNDS, delays, selection, verify)
from dispatch_report import percentile
from durable_report import check
from expiry_decisions import ROW, MISSES, event, pair
from write_order import ORIGINAL

BUDGET = 240000000
WATCH = (84814, 4436*20+14)  # key 7494 in the interrupted comparison


def owner_publications(row, raw, owner, info):
    step = CLASS_CAPACITY*PUBLICATION.size
    samples = []
    last = 0
    for seq, p in enumerate(PUBLICATION.iter_unpack(raw[owner*step:(owner+1)*step]), 1):
        if not any(p):
            continue
        kind, units, queued, begin, released, final = p
        check(seq == len(samples)+1 and 1 <= kind <= 3 and queued <= 512 and
              (1 <= units <= 8 if kind == 1 else
               1 <= units <= (21 if row["info"]["wide_reclaim"] else 12) if kind == 2 else units == 0),
              "invalid publication context")
        check(0 < last <= begin if samples else begin > 0, "missing or overlapping final flush")
        check(begin <= released and (not final or released <= final), "bad flush ordering")
        last = final
        samples.append(p)
    n = info["async_commits"]+info["ring_async_commits"]+info["expiry_commits"]
    check(n >= 3000 and len(samples) >= n and samples[n-1][-1] and
          all(p[0] != 1 for p in samples[n:]), "wrong INFO boundary")
    prefix = samples[:n]
    check([sum(p[0] == k for p in prefix) for k in (1, 2, 3)] ==
          [info["async_commits"], info["ring_async_commits"], info["expiry_commits"]] and
          sum(p[1] for p in prefix if p[0] == 1) == info["async_commits"]+info["joined_sets"] and
          sum(p[1] for p in prefix if p[0] == 2) == info["ring_retired_pages"],
          "publication counts disagree with INFO")
    return samples, prefix


def publications(row, raw, pulses):
    check(len(raw) == CLASSES_SIZE and len(pulses) == 4*LENGTH*ROUNDS*PULSE.size, "wrong trace size")
    start = row["start_ns"]
    origin = start + row["holds"]["origin"]
    selected = selection(row["case"])
    plan = delays(row["case"])
    pulse = PULSE.iter_unpack(pulses)
    result = []
    for owner, info in enumerate(row["info"]["owners"]):
        samples, prefix = owner_publications(row, raw, owner, info)
        events = []
        held = set()
        for event in range(ROUNDS//2):
            at = origin + event*2*10**9
            window = [(j, p) for j, p in enumerate(prefix, 1) if at <= p[3] < at+2*10**9]
            eligible = [(j, p) for j, p in window if not selected or p[0] == selected]
            chosen = eligible[:2*LENGTH]
            check(len(chosen) == 2*LENGTH, "incomplete injection")
            counts, requested = [0]*3, [0]*3
            for (j, p), delay in zip(chosen, plan*2, strict=True):
                check(next(pulse) == (origin, j, p[3], delay, p[4]) and
                      p[4]-p[3] >= delay and p[5] < at+2*10**9, "wrong class, position or timestamp")
                held.add(j)
                counts[p[0]-1] += 1
                requested[p[0]-1] += delay
            # Final flushes are ordered within one owner. Count all in the
            # interval, including a publication already in progress at entry.
            done = [p for p in prefix if at <= p[5] < at+BUDGET]
            groups = [sum(p[0] == 1 and p[1] == i for p in done) for i in range(1, 9)]
            events.append(dict(first=chosen[0][0], last=chosen[-1][0], counts=counts, ns=requested,
                               groups=groups, cleaned=sum(p[0] == 2 for p in done),
                               pages=sum(p[1] for p in done if p[0] == 2),
                               expiry=sum(p[0] == 3 for p in done),
                               final=sum(j in held and p[5] < at+BUDGET for j, p in chosen)))
        check(all(j in held or p[3] == p[4] for j, p in enumerate(samples, 1)), "unexpected hold")
        result.append(dict(trigger=prefix[2999][3]-start, extra=len(samples)-len(prefix), events=events))
    return dict(trace=sha256(raw).hexdigest(), owners=result)


def check_classes(row):
    verify(row, False)
    verify_backlog(row)
    data = row["classes"]
    target = selection(row["case"])
    amount = 2*sum(delays(row["case"]))
    check(len(bytes.fromhex(data["trace"])) == 32 and len(data["owners"]) == 4 and
          all(len(o["events"]) == 4 for o in data["owners"]) and
          min(o["trigger"] for o in data["owners"]) == row["holds"]["origin"], "wrong common trigger")
    for i, points in enumerate(row["backlog"]):
        flushed = sum(size*n for o in data["owners"]
                      for size, n in enumerate(o["events"][i]["groups"], 1))
        replies = points[-1]["set"][2]-points[0]["set"][2]
        # At either boundary each lane can have one flushed but unacknowledged SET.
        check(abs(flushed-replies) <= 20, "SET flushes disagree with client replies")
    for owner, o in enumerate(data["owners"]):
        info = row["info"]["owners"][owner]
        check(o["extra"] >= 0, "invalid publication suffix")
        last = 0
        for i, e in enumerate(o["events"]):
            first, second = (row["holds"]["schedule"][i*2+h][owner] for h in (0, 1))
            check(last < e["first"] == first[0] and e["first"]+LENGTH <= second[0] and
                  second[0]+LENGTH-1 <= e["last"] <=
                  info["async_commits"]+info["ring_async_commits"]+info["expiry_commits"],
                  "wrong publication sequence")
            if i == 0:
                check((e["first"] < 3000 and first[1] < o["trigger"]) or
                      (e["first"] == 3000 and first[1] == o["trigger"]) or
                      (e["first"] > 3000 and first[1] > o["trigger"]), "invalid trigger ordering")
            last = e["last"]
            counts, ns, groups = e["counts"], e["ns"], e["groups"]
            check(len(counts) == len(ns) == 3 and min(counts+ns) >= 0 and
                  sum(counts) == 2*LENGTH and sum(ns) == amount and
                  all(n <= 4000000*c and bool(n) == bool(amount and c) for c, n in zip(counts, ns)),
                  "wrong delay budget")
            check(counts[target-1] == 2*LENGTH if target else e["last"]-e["first"]+1 == 2*LENGTH,
                  "wrong writer selection")
            check(len(groups) == 8 and min(groups) >= 0 and e["expiry"] >= 0 and
                  0 <= e["cleaned"] <= e["pages"] <= e["cleaned"]*(21 if row["info"]["wide_reclaim"] else 12),
                  "invalid work per publication")
            releases = row["backlog"][i][-1]["released"][owner]
            check(max(0, releases-1) <= e["final"] <= releases and
                  e["final"] <= (sum(groups) if target == 1 else e["cleaned"] if target == 2
                                 else sum(groups)+e["cleaned"]+e["expiry"]), "missing final flush")


REDUCTIONS = ("observed", "prior_set", "cleanup", "expiry", "own", "prior", "both", "instant_set")


def set_overlaps(x, holds):
    """Time a SET spent queued or in its own descriptor stage during a hold."""
    spans, ends = holds
    entered = x[16] or x[5]
    i = bisect_right(ends, entered)
    ns = [0]*3
    own = 0
    while i < len(spans) and spans[i][0] < x[10]:
        a, b, role = spans[i]
        ns[role-1] += max(0, min(b, x[6])-max(a, entered))
        if a < x[10] and b > x[9]:
            check(role == 1 and x[9] <= a < b <= x[10], "hold crossed SET descriptor boundary")
            own += b-a
        i += 1
    return (*ns, own)


def reductions(row, projected):
    for name in REDUCTIONS:
        out = projected[name]
        for metric in ("p99_ns", "extreme"):
            value = out[metric]
            check(0 <= value <= row["decisions"]["budget"][metric], "counterfactual lengthened GETs")
            if name == "observed":
                check(value == row["decisions"]["budget"][metric], "replay changed the baseline")
            if name in ("prior_set", "cleanup", "expiry"):
                check(value >= projected["prior"][metric], "invalid prior reduction")
            if name != "instant_set":
                check(value >= projected["both"][metric] >= projected["instant_set"][metric],
                      "invalid combined reduction")
        check((out["p99_ns"] >= ORIGINAL) == (out["extreme"] > row["decisions"]["budget"]["n"]//100),
              "incorrect reranking")
    allowed = selection(row["case"])
    for role, name in enumerate(("prior_set", "cleanup", "expiry", "own"), 1):
        if not row["holds"]["requested_ns"] or (allowed and allowed != (1 if role == 4 else role)):
            check(projected[name] == projected["observed"], "saving outside selected role")


def inspect_pair(samples, put, get):
    """Allow an interrupted recording with empty rows outside the requested pair."""
    check(len(samples) == SLOTS*ROW.size and 0 <= put < get < SLOTS, "invalid recording or pair")
    found = {}
    for x in ROW.iter_unpack(samples):
        slot = 20*x[1]+x[0]-1
        if slot in (put, get) and x[24]:
            check(slot not in found, "duplicate command")
            found[slot] = x
    check(len(found) == 2, "missing SET or GET decision")
    return pair(put, get, (found[put], found[get]))


def decisions(row, samples, timing, classes):
    """Match each server decision to its client, SET publication and owner."""
    check(len(samples) == SLOTS*ROW.size, "invalid decision recording")
    offsets = array("i", [-1])*SLOTS
    for i, x in enumerate(ROW.iter_unpack(samples)):
        j = 20*x[1]+x[0]-1
        check(0 <= j < SLOTS and offsets[j] == -1, "invalid decision slot")
        offsets[j] = i*ROW.size
    check(min(offsets) >= 0, "missing decision slot")
    start = row["start_ns"]
    order = layout(7820)
    holds, writes = [], []
    for owner in range(4):
        step = CLASS_CAPACITY*PUBLICATION.size
        records = list(PUBLICATION.iter_unpack(classes[owner*step:(owner+1)*step]))
        spans = [(p[3], p[4], p[0]) for p in records if p[4] > p[3]]
        holds.append((spans, [p[1] for p in spans]))
        writes.append([p for p in records if p[0] == 1 and p[5] >= start])
    groups = [Counter() for _ in range(4)]
    history, seen = {}, set()
    ttl = dict(sets=0, reads=0, uncertain=0, misses=0, at_deadline=0, last_live=0)
    lane = [(0, None)]*20
    timelines = [[0]*len(REDUCTIONS) for _ in lane]
    projected = [[] for _ in REDUCTIONS]
    unchanged = (0,)*len(REDUCTIONS)
    roots = [0]*5
    overlapped = [0]*3
    # Classify and keep all extremes, including those outside the holds.
    late = []
    early = [[] for _ in range(4)]
    origin = row["holds"]["origin"]
    timed = row["case"] in timeline_order()
    # The calendar comparison covers all eight seconds, including gaps.
    width = 2*10**9 if timed else BUDGET
    for slot, ((key, write), (sent, end, gap_end, gap)) in enumerate(
            zip(requests(7820, SLOTS), TIMING.iter_unpack(timing[8:]), strict=True)):
        x = ROW.unpack_from(samples, offsets[slot])
        owner = order[key]
        kind = event(x, slot, write, owner)
        begin, finish = start+sent, start+end
        check(begin <= x[5] <= x[11] <= finish, "client/server disagreement")
        if write:
            groups[owner][x[9:12]] += 1
            seen.discard(key)
            if kind == "timed_set":
                ttl["sets"] += 1
                history[key] = (begin, finish, x[22])
            else:
                history.pop(key, None)
        elif key in history:
            submitted, ack, deadline = history[key]
            nil = kind in MISSES
            check(ack <= begin and (not kind.startswith("planned") or x[22] == deadline)
                  and nil == (x[21] >= deadline), "expired at the wrong server time")
            check((not nil or finish-submitted >= 99000000) and
                  (nil or (key not in seen and begin-ack < 101000000)), "client expiry bounds")
            ttl["reads"] += 1
            ttl["misses"] += nil
            ttl["uncertain"] += key not in seen and begin-ack < 101000000 and finish-submitted >= 99000000
            ttl["at_deadline"] += x[21] == deadline
            ttl["last_live"] += x[21]+1 == deadline
            if nil:
                seen.add(key)
        else:
            check(kind not in MISSES and not x[22], "untimed GET expired")

        due = slot*62500
        last, root = lane[slot%20]
        if last <= due:
            # First request after the connection caught up. Label by
            # the first hold intersecting its owner residence, if any.
            entered = x[16] or x[5]
            spans, ends = holds[owner]
            j = bisect_right(ends, entered)
            cause = 0
            if j < len(spans) and spans[j][0] < x[11]:
                a, b, role = spans[j]
                cause = 4 if write and x[9] <= a < b <= x[10] else role
            root = (cause, slot, write)
        lane[slot%20] = end, root
        burst, offset = divmod(due-origin, 2*10**9)
        # Replay entire serial connections, including requests before each
        # measurement interval. Keep dispatch overhead and other service fixed.
        interval = not write and 0 <= burst < 4 and offset < width
        saved = unchanged
        if write:
            a, b, c, own = set_overlaps(x, holds[owner])
            saved = (0, a, b, c, own, a+b+c, a+b+c+own, end-sent)
            check(saved[-2] <= saved[-1], "held longer than SET")
        service = end-max(last, due)
        clocks = timelines[slot%20]
        for j, ns in enumerate(saved):
            clocks[j] = max(clocks[j], due)+service-ns
            if interval:
                projected[j].append(clocks[j]-due)
        check(clocks[0] == end, "replay lost service time")
        if interval:
            early[burst].append((end-due, last-due, root[0], root[2]))
        if not write and end-due >= ORIGINAL and origin <= due < origin+8*10**9:
            roots[root[0]] += 1
            late.append((due, last-due >= ORIGINAL, root[1], root[2]))
            if root[1] == slot:
                overlapped[0] += 1
            if root[2]:
                overlapped[1] += 1
            if root[1] < slot and root[0]:
                overlapped[2] += 1
    for recorded, counts in zip(writes, groups, strict=True):
        for p, ((flushed, descriptor, ready), size) in zip(recorded, sorted(counts.items()), strict=True):
            check(size == p[1] and flushed <= p[3] <= p[4] <= descriptor <= p[5] <= ready,
                  "wrong SET publication group")
    windows = []
    for i in range(4):
        first = origin + i*2000000000
        part = [t-first for t, *_ in late if first <= t < first+2000000000]
        window = dict(extreme=len(part), first=min(part, default=-1), last=max(part, default=-1))
        if not timed:
            release = max(x[2] for x in row["holds"]["schedule"][2*i+1])
            window["active"] = sum(x < release-first for x in part)
        windows.append(window)
    short = [item for period in early for item in period]
    tails = [item for item in short if item[0] >= ORIGINAL]
    heads = Counter(x[2] for x in tails)
    budget = dict(n=len(short), p99_ns=percentile(sorted(x[0] for x in short), 9900),
                  seconds=[percentile(sorted(x[0] for x in part), 9900) for part in early],
                  extreme=len(tails), prior=sum(x[1] >= ORIGINAL for x in tails),
                  roots=[heads[i] for i in range(5)], from_set=sum(x[3] for x in tails))
    scenarios = {name: dict(p99_ns=percentile(sorted(v), 9900), extreme=sum(x >= ORIGINAL for x in v))
                 for name, v in zip(REDUCTIONS, projected, strict=True)}
    watched = pair(*WATCH, [ROW.unpack_from(samples, offsets[j]) for j in WATCH])
    return dict(trace=sha256(samples).hexdigest(), ttl=ttl, roots=roots, budget=budget, replay=scenarios,
                watched=watched,
                requests=len({x[2] for x in late}), leaders=overlapped[0], from_set=overlapped[1],
                following_hold=overlapped[2], windows=windows)


def check_decisions(row):
    d = row["decisions"]
    w = d["watched"]
    check((w["key"], w["version"], w["lane"], w["seq"]) == (7494, 84815, 15, 4436) and
          0 <= w["stage_to_issue_min_ns"] <= w["stage_to_issue_max_ns"] and
          w["past_deadline_ms"] == w["wall_ms"]-100 and
          (w["past_deadline_ms"] >= 0) == (w["kind"] in MISSES), "invalid watched decision")
    ttl, churn = d["ttl"], row["CHURN"]
    check(row["expiry_watch"] == 1 and len(bytes.fromhex(d["trace"])) == 32 and
          ttl["sets"] == churn["ttl_writes"] == 1800 and ttl["reads"] == churn["ttl_reads"] and
          ttl["uncertain"] == churn["uncertain"] and ttl["misses"] == row["GET_MISS"]["samples"] and
          0 <= ttl["at_deadline"] <= ttl["misses"] and 0 <= ttl["last_live"] <= ttl["reads"]-ttl["misses"],
          "wrong expiry checks")
    n = row["client"]["during"]["extreme"]
    check(len(d["roots"]) == 5 and min(d["roots"]) >= 0 and sum(d["roots"]) == n and
          0 <= d["leaders"] <= d["requests"] <= n and bool(n) == bool(d["requests"]) and
          0 <= d["following_hold"] <= n-d["roots"][0] <= d["following_hold"]+d["leaders"] and
          d["roots"][4] <= d["from_set"] <= n, "invalid connection roots")
    b = d["budget"]
    timed = row["case"] in timeline_order()
    expected = (row["client"]["during"]["n"] if timed else
                sum(w[-1]["get"][0]-w[0]["get"][0] for w in row["backlog"]))
    check(len(b["seconds"]) == 4 and b["n"] == expected
          and 0 < min(b["seconds"]) <= b["p99_ns"] <= max(b["seconds"]) <= row["GET"]["max_ns"]
          and (b["p99_ns"] >= ORIGINAL) == (b["extreme"] > b["n"]//100)
          and 0 <= b["extreme"] == sum(b["roots"]) <= min(b["n"], n)
          and all(0 <= a <= c for a, c in zip(b["roots"], d["roots"], strict=True))
          and b["roots"][4] <= b["from_set"] <= min(d["from_set"], b["extreme"])
          and 0 <= b["prior"] <= min(b["extreme"], row["client"]["during"]["prior"]), "wrong early tail")
    reductions(row, d["replay"])
    check(len(d["windows"]) == 4, "incomplete event checks")
    for i, w in enumerate(d["windows"]):
        total = sum(v["extreme"] for v in row["client"]["windows"][2*i:2*i+2])
        check(w["extreme"] == total and (0 <= w["first"] <= w["last"] < 2*10**9 if total else
               w["first"] == w["last"] == -1), "wrong event extremes")
        if not timed:
            end = max(x[2] for x in row["holds"]["schedule"][2*i+1])-row["holds"]["origin"]-2*i*10**9
            check(0 <= w["active"] <= total and (not total or
                  ((w["first"] < end) == bool(w["active"]) and (w["last"] < end) == (w["active"] == total))),
                  "wrong number before release")


def collect(path):
    row = backlog(path)
    row["classes"] = publications(row, (path/"classes.bin").read_bytes(), (path/"pulses.bin").read_bytes())
    check_classes(row)
    if row.get("expiry_watch"):
        row["decisions"] = decisions(row, (path/"expiry.bin").read_bytes(),
                                     (path/"timings.bin").read_bytes(), (path/"classes.bin").read_bytes())
        check_decisions(row)
    return row


def label(row):
    return row["case"].split("-")[1].removeprefix("dpulse").replace("roles", "-")


def table(rows):
    yield "| Target | Pass | Full p99 ms | Eight seconds p99 ms | First 240 ms p99 ms | ≥47.186 ms | First 240 ms ≥47.186 ms | Last release ms |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        h = r["holds"]
        ends = [(max(a[2] for a in group)-h["origin"]-i*2*10**9)/10**6
                for i, group in enumerate(h["schedule"][1::2])]
        full, middle, first = r["GET"], r["client"]["during"], r["decisions"]["budget"]
        yield (f"| {label(r)} | {r['case'][-1]} | {full['p99_ns']/1e6:.3f} | {middle['p99_ns']/1e6:.3f} | "
               f"{first['p99_ns']/1e6:.3f} | {middle['extreme']:,} | {first['extreme']:,} | "
               f"{min(ends):.1f}–{max(ends):.1f} |")


def counts(rows):
    yield "| Target | SET commits | SETs flushed | Cleanup commits | Pages retired | Expiry commits | GETs pending | Client SET replies |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for case in dict.fromkeys(map(label, rows)):
        pair = [r for r in rows if label(r) == case]
        events = [e for r in pair for owner in r["classes"]["owners"] for e in owner["events"]]
        batches = sum(sum(e["groups"]) for e in events)
        sets = sum(i*n for e in events for i, n in enumerate(e["groups"], 1))
        clean, pages, expiry = (sum(e[k] for e in events) for k in ("cleaned", "pages", "expiry"))
        pending = sum(p[-1]["get"][0]-p[-1]["get"][2] for r in pair for p in r["backlog"])
        replies = sum(p[-1]["set"][2]-p[0]["set"][2] for r in pair for p in r["backlog"])
        yield (f"| {case} | {batches:,} | {sets:,} | {clean:,} | {pages:,} | {expiry:,} | "
               f"{pending:,} | {replies:,} |")


def replays(rows):
    yield "| Target | Pass | Observed | Earlier SET | Cleanup | Expiry | Own | All earlier | Earlier + own | Zero SET RTT |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        if label(r) in ("all-4", "all-7"):
            values = [r["decisions"]["replay"][name]["p99_ns"] for name in REDUCTIONS]
            yield f"| {label(r)} | {r['case'][-1]} | " + " | ".join(f"{n/1e6:.3f}" for n in values) + " |"


def verify_all(rows):
    check([r["case"] for r in rows] == class_order(), "missing or reordered trials")
    for row in rows:
        check_classes(row)
        check_decisions(row)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    source.add_argument("--inspect", type=Path, help="read the recorded SET/GET pair from expiry.bin")
    cli.add_argument("--slots", nargs=2, type=int, default=WATCH, metavar=("PUT", "GET"))
    args = cli.parse_args()
    if args.inspect:
        print(json.dumps(inspect_pair(args.inspect.read_bytes(), *args.slots)))
        raise SystemExit(0)
    runs = ([collect(args.collect/case) for case in class_order()] if args.collect
            else list(map(json.loads, args.results.read_text().splitlines())))
    verify_all(runs)
    if args.collect:
        for record in runs:
            print(json.dumps(record, separators=(",", ":")))
    else:
        print("\n".join(table(runs)))
        print()
        print("\n".join(counts(runs)))
        print()
        print("\n".join(replays(runs)))
