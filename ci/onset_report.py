# SPDX-License-Identifier: BUSL-1.1
"""Replay intact serial queues from the versioned-capacity arrival log."""
from bisect import bisect_right
from collections import Counter
from functools import lru_cache
import gzip
import json
from pathlib import Path
import sys

from cache_schedule import generator
from compact_report import check, shard, table
from protect_report import FLOOR, TARGET, read, schedule as owner_totals, validate
from pulse_report import LIMIT, SECOND, THRESHOLD, intersect

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/queue-onset"
LANES, RATE, SECONDS = 16, 16000, 60
STEP = SECOND // RATE
STRIDE = LANES * STEP


@lru_cache(maxsize=1)
def schedule():
    # The hot cohort has its own generator. Every lane takes exactly
    # two words from the main generator, for key selection and operation.
    ops = bytearray(RATE * SECONDS)
    owners = bytearray(len(ops))
    destinations = [shard(i.to_bytes(8, "little")+bytes(range(248)), 4) for i in range(8192)]
    for i in range(LANES):
        rng, cohort = generator(42+i), generator(1042+i)
        for j in range(i, len(ops), LANES):
            base, width = (0, 512) if cohort(32)%100 < 90 else (512, 7680)
            owners[j] = destinations[base+rng(32)%(width//LANES)*LANES+i]
            ops[j] = rng(32) % 100 < 85
    counts = Counter(zip(ops, owners))
    for owner, (_, gets, sets) in enumerate(owner_totals()[0]):
        check((counts[1,owner], counts[0,owner]) == (gets, sets), "owner schedule disagrees")
    return bytes(ops), bytes(owners)


# Small exchanges in queues with no long delays only contribute totals.
# Each row covers one scheduled second, in this order.
FIELDS = ("gets", "sets", "late", "after_get", "after_set", "blocked", "other",
          "reply", "set_dispatch", "set_reply", "max_get", "max_set", "max_service")


def charge(t, get, after_get, wait, other, reply):
    elapsed = wait + other + reply
    if get:
        t[0] += 1
        t[2] += elapsed >= TARGET
        if wait:
            t[3 if after_get else 4] += 1
        t[5] += wait
        t[6] += other
        t[7] += reply
        t[10] = max(t[10], elapsed)
    else:
        t[1] += 1
        t[8] += wait + other
        t[9] += reply
        t[11] = max(t[11], elapsed)
    t[12] = max(t[12], other+reply)


def pack(source, dest):
    # Start a new queue even on equality. Keep every serial exchange
    # through the next idle boundary, including later SETs and the drain.
    ops, _ = schedule()
    stop = len(ops)
    outside = [[0]*len(FIELDS) for _ in range(SECONDS)]
    previous = [0]*LANES
    pending = [[] for _ in range(LANES)]
    keep = [False]*LANES
    queues = []

    def close(i):
        if keep[i]:
            queues.append([pending[i][0][0], [[d, r] for _, _, d, r in pending[i]]])
        else:
            for j, wait, d, r in pending[i]:
                charge(outside[j//RATE], ops[j], ops[j-LANES], wait, d, r)
        pending[i].clear()
        keep[i] = False

    count = 0
    with (source/"arrivals").open("rb") as lines:
        for j, line in enumerate(lines):
            tag, lane, seq, op, due, sent, end = line.split()
            i = j % LANES
            due, sent, end = int(due), int(sent), int(end)
            ready = max(previous[i], due)
            check(j < stop and tag == b"CLIENT" and int(lane) == i+1 and int(seq) == j//LANES and
                  op == (b"GET" if ops[j] else b"SET") and due == j*STEP and ready <= sent <= end,
                  f"wrong versioned arrival at {j}")
            if ready == due:
                close(i)
            pending[i].append((j, ready-due, sent-ready, end-sent))
            if end-ready >= THRESHOLD or end-due >= FLOOR:
                keep[i] = True
            previous[i] = end
            count += 1
    check(count == stop, "incomplete arrival trace")
    for i in range(LANES):
        close(i)
    dest.mkdir()
    for name in ("result", "client"):
        (dest/name).write_bytes((source/name).read_bytes())
    with (dest/"outside").open("x") as f:
        print(" ".join(FIELDS), file=f)
        for row in outside:
            print(*row, file=f)
    with (dest/"queues.jsonl.gz").open("xb") as f, gzip.GzipFile(fileobj=f, mode="wb", mtime=0) as z:
        for q in sorted(queues):
            z.write((json.dumps(q, separators=(",", ":"))+"\n").encode())


def progress(watch, duration):
    check(watch["threshold_ns"] == THRESHOLD and 0 <= watch["phase_ns"] < 60*SECOND and
          len(watch["workers"]) == 2 and len(watch["exchanges"]) <= LIMIT, "bad watch")
    observer = watch["observer"]
    check(observer["first"] <= 0 and observer["last"] >= duration, "short observer")
    for rec in [observer, *watch["workers"]]:
        prev = rec["first"]
        check(-SECOND <= prev <= rec["last"] <= observer["last"] and
              len(rec["gaps"]) <= LIMIT and rec["visits"] > len(rec["gaps"]), "bad progress")
        for a,b in rec["gaps"]:
            check(prev <= a <= b-THRESHOLD and b <= rec["last"], "bad progress gap")
            prev = b
    for w, rec in enumerate(watch["workers"]):
        check(rec["last"] >= SECONDS*SECOND-(2-w)*STEP and rec["visits"] >= SECONDS*RATE//2,
              "incomplete polling")
    both = intersect(*(w["gaps"] for w in watch["workers"]))
    return both, intersect(both, observer["gaps"])


def reconcile(totals, row):
    check(len(totals) == len(row["windows"]) == SECONDS, "missing seconds")
    for t, w in zip(totals, row["windows"], strict=True):
        check(t[:3] == [w[k] for k in ("gets", "sets", "late")] and t[10] == w["max_ns"],
              "window disagrees with queues")
    _, _, _, g, s, wait, other, reply, sd, sr = [sum(t[k] for t in totals) for k in range(10)]
    check(dict(after_get=g, after_set=s, blocked_ns=wait, other_ns=other) == row["DISPATCH"],
          "prior delay or dispatch mismatch")
    for op, d, r, col in (("GET", wait+other, reply, 10), ("SET", sd, sr, 11)):
        check(row[op+"_SUM"] == dict(dispatch_ns=d, rtt_ns=r, elapsed_ns=d+r) and
              row[op]["max_ns"] == max(t[col] for t in totals), "latency totals mismatch")


def overlap(spans, start, end):
    # Clip each joint gap independently. The intersection lists are
    # sorted and disjoint. Do not charge any part of a prior wait twice.
    total = 0
    for i in range(bisect_right(spans, start, key=lambda gap: gap[1]), len(spans)):
        a,b = spans[i]
        if a >= end:
            break
        total += min(end, b)-max(start, a)
    return total


def minimum_costs(excess):
    # In a continuously occupied queue elapsed = STRIDE + sum(service
    # - STRIDE). Give every other exchange the full stride for free.
    need = FLOOR - STRIDE
    for n, amount in enumerate(sorted(excess, reverse=True), 1):
        need -= amount
        if need <= 0:
            return n
    raise ValueError("insufficient excess for the first crossing")


def replay(start, pairs, ops, totals, slow, both, joint, sockets=None):
    """One serial busy period. Each shorter replay begins idle too."""
    previous = -1
    head = None
    reached = False
    observed = Counter(queues=1)
    variants = ("first", "gets", "sets", "dispatch", "reply", "both", "joint")
    clocks = [0]*len(variants)
    onset = None
    largest = 0
    largest_slot = start
    largest_sent = largest_end = 0
    excess = []
    first_stall = True
    for i, (other, reply) in enumerate(pairs):
        j = start+i*LANES
        due = j*STEP
        ready = max(due, previous)
        wait = ready-due
        get = ops[j]
        service = other+reply
        sent, end = ready+other, ready+service
        elapsed = end-due
        check(type(other) is type(reply) is int and min(other,reply) >= 0 and
              bool(wait) == bool(i), "invalid or disconnected queue")
        if sockets is not None:
            sockets[j%LANES].append((sent, end, j))
        charge(totals[j//RATE], get, ops[j-LANES], wait, other, reply)
        if head is not None:
            head[4] += 1
            if get and elapsed >= TARGET:
                head[5] += 1
                head[6] += wait
        stall = service >= THRESHOLD
        if stall:
            head = [j, ready, sent, end, 0, 0, 0]
            slow.append(head)
        if elapsed >= FLOOR:
            reached = True
        if onset is None and service > STRIDE:
            excess.append(service-STRIDE)
            if service > largest:
                largest, largest_slot = service, j
                largest_sent, largest_end = sent, end
        if reached and onset is None:
            onset = Counter(periods=1, starts_set=1-ops[start], crosses_set=1-get,
                            direct=largest >= FLOOR, before=sent-due >= FLOOR,
                            repeated=largest < FLOOR, crossing_slot=j, first_slot=start,
                            first_due=start*STEP, first_finish=end, largest=largest,
                            needed=minimum_costs(excess), over=len(excess), largest_slot=largest_slot,
                            sent=largest_sent, end=largest_end,
                            both_hit=overlap(both, start*STEP, end) >= THRESHOLD,
                            joint_hit=overlap(joint, start*STEP, end) >= THRESHOLD)
        # Cap work after release at one lane interval. Alter exactly one
        # component in each replay. Hold subsequent service costs fixed.
        clipped = min(service, STRIDE)
        costs = (clipped if stall and first_stall else service,
                 clipped if get else service, service if get else clipped,
                 min(other, STRIDE)+reply, other+min(reply, STRIDE),
                 service-overlap(both, ready, end), service-overlap(joint, ready, end))
        if stall:
            first_stall = False
        for k, cost in enumerate(costs):
            clocks[k] = max(due, clocks[k])+cost
            if get and clocks[k]-due >= FLOOR:
                observed[variants[k]] += 1
        if get and elapsed >= FLOOR:
            observed["slow"] += 1
            observed["prior"] += wait >= FLOOR
            observed["solo"] += service >= FLOOR
        previous = end
    check(reached or head is not None, "extraneous queue")
    if observed["slow"]:
        observed.update({k: onset[k] for k in ("periods", "starts_set", "crosses_set", "direct",
                                                "before", "repeated", "both_hit", "joint_hit")})
        observed["multi_reads"] = observed["slow"] * onset["repeated"]
        observed["joint_reads"] = observed["slow"] * onset["joint_hit"]
    return previous, observed, onset


def witnesses(sockets, owners, slot, sent, end):
    # A positive result requires a complete *different* exchange nested
    # strictly inside this reply interval. Missing short queues can only
    # reduce coverage. Each lane is ordered by both send and completion.
    seen, workers = set(), set()
    for lane, items in enumerate(sockets):
        if lane == slot%LANES:
            continue
        first = bisect_right(items, sent, key=lambda x: x[0])
        for i in range(first, len(items)):
            _, finished, j = items[i]
            if finished >= end:
                break
            seen.add(owners[j])
            if lane%2 == slot%2:
                workers.add(owners[j])
    return Counter(any=bool(seen), worker=bool(workers), owner=owners[slot] in seen,
                   matched=owners[slot] in workers, all_owners=len(seen) == 4)


def inspect(folder, watched):
    row = read(folder)
    plan = row["plan"].copy()
    check(plan.pop("watch_cpu", None) == (7 if watched else None) and
          ("WATCH" in row) == watched, "wrong observer")
    base = validate(dict(row, plan=plan), True, 1, 512)
    duration = SECONDS*SECOND+row["LOAD"]["drain_ns"]
    both, joint = progress(row["WATCH"], duration) if watched else ([], [])
    fields, *lines = (folder/"outside").read_text().splitlines()
    check(tuple(fields.split()) == FIELDS and len(lines) == SECONDS, "wrong outside coverage")
    totals = [list(map(int, line.split())) for line in lines]
    for t in totals:
        check(len(t) == len(FIELDS) and min(t) >= 0 and max(t[10:12]) < FLOOR and
              t[12] < THRESHOLD and max(t[2], t[3]+t[4]) <= t[0], "invalid outside totals")
    outside = sum(t[2] for t in totals)
    missed = sum(t[2] > w["gets"]//100 for t,w in zip(totals, row["windows"], strict=True))
    ops, owners = schedule()
    last, previous, result, slow = -1, [0]*LANES, Counter(), []
    sockets = [[] for _ in range(LANES)]
    examples = []
    with gzip.open(folder/"queues.jsonl.gz", "rt") as f:
        for line in f:
            j, pairs = json.loads(line)
            check(type(j) is int and last < j and pairs and j+(len(pairs)-1)*LANES < len(ops) and
                  previous[j%LANES] <= j*STEP, "unordered or overlapping periods")
            end, stats, onset = replay(j, pairs, ops, totals, slow, both, joint, sockets)
            last = j
            previous[j%LANES] = end
            check(end <= duration and (j+len(pairs)*LANES >= len(ops) or
                  end <= (j+len(pairs)*LANES)*STEP), "truncated period or drain")
            result.update(stats)
            if stats["slow"]:
                examples.append((onset, stats))
    reconcile(totals, row)
    for a,_ in examples:
        result.update(witnesses(sockets, owners, a["largest_slot"], a["sent"], a["end"]))
    check(result["prior"] >= base["prior"] and result["slow"] <= base["late"], "impossible counts")
    if watched:
        check(sorted(slow) == row["WATCH"]["exchanges"], "wrong slow exchanges or followers")
    result.update(p99=row["GET"]["p99_ns"], late=base["late"], missed=base["missed"],
                  outside=outside, outside_missed=missed,
                  drain=row["LOAD"]["drain_ns"], gaps=len(joint), exchanges=len(slow))
    return result, examples, {e[0] for e in slow}


def coincidence(groups):
    # Compare the same arrivals across all four runs. Do not count
    # multiple late followers of one event as repeated onsets.
    counts = Counter(j for group in groups for j in group)
    return [sum(counts.values()), *(sum(n == i for n in counts.values()) for i in range(1,5))]


def report(root=ARCHIVE):
    runs = [inspect(root/f"protect-onset-{i}", i in (2,3)) for i in range(1,5)]
    rows = [r[0] for r in runs]
    table(["Run", "Observer", "GET p99 ms", "Late GETs", "Seconds missed", "Drain ms",
           "GETs ≥47.186 ms", "Prior alone ≥47.186 ms", "Own cost ≥47.186 ms"],
          [(i, "On" if i in (2,3) else "Off", f'{s["p99"]/1e6:.3f}', s["late"], s["missed"],
            f'{s["drain"]/1e6:.3f}', s["slow"], s["prior"], s["solo"]) for i,s in enumerate(rows,1)])
    table(["Run", "Queues", "Started with SET", "SET crossed first", "Before send",
           "Accumulated", "GETs in accumulated queues"],
          [(i, *(s[k] for k in ("periods", "starts_set", "crosses_set", "before", "repeated", "multi_reads")))
           for i,s in enumerate(rows,1)])
    table(["Run", "Socket", "First due s", "Crossed at s", "Exchanges", "Over 1 ms", "At least",
           "Largest cost ms", "GETs ≥47.186 ms"],
          [(i, a["first_slot"]%LANES+1, f'{a["first_due"]/SECOND:.6f}', f'{a["first_finish"]/SECOND:.6f}',
            (a["crossing_slot"]-a["first_slot"])//LANES+1, a["over"], a["needed"],
            f'{a["largest"]/1e6:.3f}', s["slow"])
           for i,(_,episodes,_) in enumerate(runs,1) if episodes
           for a,s in [max(episodes, key=lambda t:t[1]["slow"])]])
    table(["Run", "Observed", "First ≥5 ms", "GET costs", "SET costs", "Dispatch", "Reply"],
          [(i, *(s[k] for k in ("slow", "first", "gets", "sets", "dispatch", "reply")))
           for i,s in enumerate(rows,1)])
    table(["Run", "Shared gaps", "Queues", "Both workers", "All three", "GETs in these queues",
           "Replay both", "Replay all three"],
          [(i, *(rows[i-1][k] for k in ("gaps", "periods", "both_hit", "joint_hit", "joint_reads",
                                         "both", "joint"))) for i in (2,3)])
    table(["Run", "Exchanges ≥5 ms", "Late GETs outside", "Seconds still missing"],
          [(i, s["exchanges"], s["outside"], s["outside_missed"]) for i,s in enumerate(rows,1)])
    table(["Event", "Occurrences", "One run", "Two runs", "Three runs", "All four"],
          [(label, *coincidence([{a[key] for a,_ in episodes} for _,episodes,_ in runs]))
           for label,key in (("Queue start", "first_slot"), ("Largest cost", "largest_slot"),
                             ("First crossing", "crossing_slot"))] +
          [("Cost ≥5 ms", *coincidence([slow for _,_,slow in runs]))])
    table(["Run", "Queues", "Another reply", "Same worker", "Same owner", "Same worker and owner",
           "All owners"],
          [(i, *(s[k] for k in ("periods", "any", "worker", "owner", "matched", "all_owners")))
           for i,s in enumerate(rows,1)])


if __name__ == "__main__":
    if sys.argv[1:2] == ["pack"]:
        src, dest = map(Path, sys.argv[2:])
        dest.mkdir(parents=True, exist_ok=True)
        for i in range(1,5):
            name = f"protect-onset-{i}"
            pack(src/name, dest/name)
            inspect(dest/name, i in (2,3))
        report(dest)
    else:
        report(Path(sys.argv[1]) if len(sys.argv) == 2 else ARCHIVE)
