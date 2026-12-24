# SPDX-License-Identifier: BUSL-1.1
"""Account for GET service on each kernel and validate predicted guest timing windows."""
import argparse
from bisect import bisect_left, bisect_right
from hashlib import sha256
import json
from pathlib import Path
import sys

from cycle_ledger import layout, replay, requests
from dispatch_report import percentile, TARGET
from durable_report import check
from expiry_decisions import ROW, MISSES, event
from guest_accounting import span
from guest_period import predicted, near_minute
from owner_watch import HEADER, EVENT, STRIDE
from step_trial import cases, KEYS, RATE, SECONDS, LIMIT
from write_order import ORIGINAL

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from arrival_period import examine

COUNT = RATE*SECONDS
TICK = 10**9//RATE
PHASES = "PAIS"
FLOOR = 1000000
N = 163200
# Upper histogram edge of the largest sample that still met the deadline.
LAST_ON_TIME_BIN = percentile([TARGET-1, 2*TARGET], 5000)
STAGES = ("prior", "dispatch", "admission", "inbound", "queue", "prepare", "io", "result", "reply")


def crossing(totals, due, free, sent, x, end):
    """First deadline crossing, and stages independently as long as the budget."""
    # Direct requests have no inbound handoff. An inline GET has no I/O.
    marks = (due, free, sent, x[5], x[16] or x[5], x[6], x[7] or x[11], x[8] or x[11], x[11], end)
    check(end-due >= TARGET, "deadline met")
    for name, a, b in zip(STAGES, marks[:-1], marks[1:], strict=True):
        check(a <= b, "unordered stage")
        item = totals[name]
        item["first"] += a < due+TARGET <= b
        item["alone"] += b-a >= TARGET
        item["ns"] += b-a


def at_deadline(edge, x, deadline, commands, finish, stop, gap):
    """Distinguish a late result on the owner from a late callback on the qpair."""
    if x[7] and x[7] < deadline <= x[8]:
        # A non-shared read arms its watch after the decision sample
        # and before submit returns. A full slot array may cause the
        # owner to make other progress here. Never infer identity from
        # a nearest timestamp or match a different owner's operation.
        events = commands[x[4]]
        i = bisect_left(events, (x[20],))
        j = bisect_left(events, (x[7]+1,))
        if i == j:
            edge["no_slow"] += 1
        elif j-i > 1:
            edge["ambiguous"] += 1
        else:
            begin, end, checks, last, span = events[i]
            if not (x[7] <= end <= x[8]):
                edge["ambiguous"] += 1
                return
            edge["frequent" if span < 50000 else "long" if span >= LIMIT else "middle"] += 1
            edge["pending"] += deadline <= end
            edge["inside"] += span >= LIMIT and last-span < deadline <= last
    elif x[11] < deadline <= finish:
        # A client can finish while the server is between handing bytes
        # to the socket and marking the reply as sent.
        if deadline <= x[17]:
            edge["release"] += 1
        elif deadline <= x[18]:
            edge["receive"] += 1
        elif deadline <= x[12]:
            edge["send"] += 1
        else:
            edge["verification"] += 1
        edge["poll"] += stop-gap < deadline <= stop
        edge["poll_long"] += gap >= LIMIT and stop-gap < deadline <= stop
        edge["early"] += finish <= x[12]


EDGE_FIELDS = ("no_slow", "ambiguous", "frequent", "middle", "long", "pending", "inside",
               "release", "receive", "send", "verification", "poll", "poll_long", "early")


def verify_edges(a):
    e = a["edges"]
    read = a["crossings"]["io"]["first"]
    reply = a["crossings"]["reply"]["first"]
    candidates = e["frequent"]+e["middle"]+e["long"]
    check(set(e) == set(EDGE_FIELDS) and all(type(v) is int and v >= 0 for v in e.values()) and
          candidates+e["no_slow"]+e["ambiguous"] == read and e["pending"] <= candidates and
          e["inside"] <= min(e["long"], e["pending"]) and
          e["release"]+e["receive"]+e["send"]+e["verification"] == reply and
          e["poll_long"] <= e["poll"] <= reply and e["early"] <= reply-e["verification"],
          "unbalanced read or reply intervals")


def p99(times):
    return percentile(sorted(times), 9900)


def segments(intervals, threshold=LIMIT):
    """Count gaps, including time charged as CPU by the local kernel."""
    check(all(b-a >= threshold and c >= 0 for a,b,c in intervals), "bad phase or CPU samples")
    return dict(n=len(intervals), slow=sum(b-a >= FLOOR for a,b,_ in intervals),
                low=sum(5*c <= b-a for a,b,c in intervals),
                max_ns=max((b-a for a,b,_ in intervals), default=0))


def spare(data):
    check(data["cpu"] == 12 and data["marks"] > 0 and data["before"][0] == data["after"][0],
          "missing spare CPU")
    prev = data["first"][4]
    gaps = []
    for a,b,c,d in data["gaps"]:
        wall, cpu, voluntary, involuntary = span(a,d)
        check(prev <= b[4] and a[4] <= b[0] <= b[4] <= c[0] <= c[4] <= d[0]
              and LIMIT <= c[4]-b[4] <= wall, "invalid witness interval")
        gaps.append((b[4], c[4], cpu, voluntary+involuntary))
        prev = c[4]
    check(prev <= data["last"][4], "clock ended before last observation")
    return gaps


def owners(raw, first, last):
    check(len(raw) == STRIDE*4, "incomplete owner log")
    events, reads = [], [[] for _ in range(4)]
    for i in range(4):
        offset = i*STRIDE
        version, owner, start, end, n, lost, marks, threshold = HEADER.unpack_from(raw, offset)
        check((version, owner, lost, threshold) == (1, i, 0, LIMIT) and start <= first < last <= end and
              HEADER.size+n*EVENT.size <= STRIDE and marks > 0, "missing owner events")
        offset += HEADER.size
        prior, part = start, []
        for k,a,b,c,x,y in EVENT.iter_unpack(raw[offset:offset+n*EVENT.size]):
            check(start <= a < b <= end and b-a >= LIMIT, "invalid owner clock bounds")
            if chr(k) in PHASES:
                check(not x and not y and prior <= a, "overlap on one owner")
                prior = b
                if first <= a < last:
                    part.append((a,b,c,chr(k)))
            else:
                check(chr(k) in "RWF" and a <= x-y < x <= b and b-a <= (c+1)*y, "invalid I/O gap")
                if chr(k) == "R":
                    reads[i].append((a,b,c,x,y))
        events.append(part)
        reads[i].sort()
    return events, reads


class Gaps:
    def __init__(self, ranges):
        self.items = ranges
        self.ends = [b for a,b,*_ in ranges]
        check(all(a < b and (not j or a >= self.ends[j-1]) for j,(a,b,*_) in enumerate(ranges)),
              "overlapping thread intervals")

    def hits(self, start, end):
        i = bisect_right(self.ends, start)
        return start < end and i < len(self.items) and self.items[i][0] < end


def threads(raw, schedule):
    info, steps, clients = {}, [[], []], []
    for line in raw.splitlines():
        if line.startswith(b"CLIENT "):
            _, lane, seq, kind, due, sent, end, stop, gap = line.split()
            j = len(clients)
            check((int(lane), int(seq), int(due)) == (j%20+1, j//20, j*TICK)
                  and kind in (b"GET", b"SET"), "bad client schedule")
            clients.append((kind == b"SET", int(sent), int(end), int(stop), int(gap)))
        elif line.startswith(b"WORKER "):
            i, first, last, marks, n = map(int, line.split()[1:])
            check(i in (0,1) and i not in info and first < last and marks >= n, "invalid worker")
            info[i] = (first,last,n)
        elif line.startswith(b"STEP "):
            _, worker, action, j, a, b, cpu = line.split()
            i,j,a,b,cpu = map(int, (worker,j,a,b,cpu))
            check(0 <= j < COUNT and j%2 == i and action in (b"I", b"C", b"W", b"R") and
                  info[i][0] <= a < b <= info[i][1] and b-a >= LIMIT, "invalid step")
            steps[i].append((a,b,cpu))
    check(len(clients) == COUNT and len(info) == 2, "wrong sample count")
    for i,s in enumerate(steps):
        first,last,n = info[i]
        check(n == len(s) and first <= schedule+clients[i][1] and
              last >= schedule+max(x[2] for x in clients[i::2]), "incomplete worker recording")
    return clients, [Gaps(v) for v in steps]


def simultaneous(groups, start, end):
    """Intersection of recorded intervals on the same steady clock."""
    # Keep adjacent marks distinct. A sample at the boundary is progress.
    common = [(start, end)]
    for group in groups:
        result = []
        left = 0
        for a,b,*_ in group:
            while left < len(common) and common[left][1] <= a:
                left += 1
            j = left
            while j < len(common) and common[j][0] < b:
                x,y = common[j]
                if min(y,b)-max(x,a) >= LIMIT:
                    result.append((max(x,a), min(y,b)))
                j += 1
        common = result
    return common


def shared(groups, start, end, samples):
    common = simultaneous(groups, start, end)
    duration, first, last = max(((b-a,a,b) for a,b in common), default=(0,0,0))
    milestones = sum(first < t < last for x in samples for t in (x[5], x[6], x[11], x[12])) if duration else 0
    witness = []
    if duration:
        for group in groups:
            match, = [list(g[:3]) for g in group if g[0] <= first < last <= g[1]]
            witness.append(match)
    return dict(n=len(common), ms=sum(b-a>=FLOOR for a,b in common), bounds=witness,
                minute=sum(near_minute(a) for a,b in common if b-a>=FLOOR),
                begin=first, duration_ns=duration, recorded=milestones,
                total_ns=sum(b-a for a,b in common))


def replay_silence(commands, origin, intervals, threshold, lanes=20):
    """Compress only measured joint gaps in service, once per lane."""
    gaps = [(a-origin,b-origin) for a,b in intervals if b-a >= threshold]
    ends = Gaps(gaps).ends
    observed = [0]*lanes
    model = [0]*lanes
    costs = []
    removed = 0
    for j,(write, sent, end, *_) in enumerate(commands):
        lane = j%lanes
        due = j*TICK
        free = max(due,observed[lane])
        check(free <= sent < end, "invalid serial exchange")
        observed[lane] = end
        lost = 0
        i = bisect_right(ends, free)
        while i < len(gaps) and gaps[i][0] < end:
            a,b = gaps[i]
            lost += min(b,end)-max(a,free)
            i += 1
        removed += lost
        available = max(due,model[lane])
        model[lane] = available+(end-free)-lost
        check(available <= model[lane] <= end and (gaps or model[lane] == end), "invalid replay")
        if not write:
            costs.append(model[lane]-due)
    return dict(count=len(gaps), removed_ns=removed, p99_ns=p99(costs), max_ns=max(costs),
                extreme=sum(t >= ORIGINAL for t in costs), late=sum(t >= TARGET for t in costs))


def silences(groups, start, end, milestones, commands, origin):
    gaps = simultaneous(groups, start, end)
    quiet = []
    for a,b in gaps:
        j = bisect_right(milestones, a)
        if j == len(milestones) or milestones[j] >= b:
            quiet.append((a,b))
    return dict(intervals=quiet, long=replay_silence(commands, origin, quiet, FLOOR),
                all=replay_silence(commands, origin, quiet, LIMIT))


def trace(row, path, local, monitored):
    log = (path/"client").read_bytes()
    raw = (path/"expiry.bin").read_bytes()
    phases = (path/"phases.bin").read_bytes()
    check(len(raw) == COUNT*ROW.size, "invalid request recording")
    samples = [None]*COUNT
    for x in ROW.iter_unpack(raw):
        j = x[1]*20+x[0]-1
        check(0 <= j < COUNT and samples[j] is None, "invalid server slot")
        samples[j] = x
    first = min(x[5] for x in samples)
    last = max(x[12] for x in samples)
    groups, callbacks = owners(phases, first, last)
    origins = [Gaps(group) for group in groups]
    obs = None
    clock = []
    if monitored:
        data = json.loads((path/"witness").read_text())
        check(data["first"][4] <= first < last <= data["last"][4], "incomplete witness")
        clock = [x for x in spare(data) if first <= x[0] < last]
        obs = dict(**segments([x[:3] for x in clock]), predicted=sum(predicted(x[0]) for x in clock),
                   switches=sum(x[3] for x in clock), throttled=data["after"][1]-data["before"][1],
                   trace=sha256((path/"witness").read_bytes()).hexdigest())
    witness = Gaps(clock)
    start = row["schedule_ns"]
    commands, workers = threads(log, start)
    all_events = [x for group in groups for x in group]
    active = [x for x in all_events if x[3] != "P"]
    def stats(t):
        return dict(**segments([x[:3] for x in t]), predicted=sum(predicted(x[0]) for x in t),
                    witness=sum(witness.hits(a,b) for a,b,*_ in t))
    server = dict(phases=stats(all_events), active=stats(active), owners=[stats(g) for g in groups])
    server["common"] = shared(groups, first, last, samples)
    if monitored:
        server["spare"] = shared(groups+[clock], first, last, samples)
    if local:
        both = groups+[w.items for w in workers]
        server["client"] = shared(both, first, last, samples)
        if monitored:
            server["all"] = shared(both+[clock], first, last, samples)
    prev = [0]*20
    reads, sets, history = [], [], {}
    checked = missing = 0
    route = layout(KEYS)
    remaining = {k:dict(first=0, alone=0, ns=0) for k in STAGES}
    edge = dict.fromkeys(EDGE_FIELDS, 0)
    for slot, ((key, write), x, command) in enumerate(zip(requests(KEYS, COUNT), samples, commands, strict=True)):
        kind = event(x, slot, write, route[key])
        put, sent, end, stop, gap = command
        due = slot*TICK
        free = max(prev[slot%20], due)
        check(put == write and free <= sent <= stop-gap < stop <= end, "bad client timing")
        prev[slot%20] = end
        if local:
            check(start+sent <= x[5] <= x[11] <= start+end, "server outside local exchange")
        if write:
            if kind == "timed_set":
                history[key] = x[22]
            else:
                history.pop(key, None)
            sets.append((sent-due,end-sent,end-due))
            continue
        if key in history:
            check((kind in MISSES) == (x[21] >= history[key]) and
                  (not kind.startswith("planned") or x[22] == history[key]), "server expiry mismatch")
            checked += 1
            missing += kind in MISSES
        else:
            check(kind not in MISSES and not x[22], "untimed GET expired")
        before, ready = x[5], x[11]
        post, dequeue, released, received = x[15:19]
        transfer = (dequeue-post)+(received-released)
        queue = x[6]-(dequeue or before)
        io = x[8]-x[7]
        contacted = origins[x[3]].hits(before, x[12]) or origins[x[4]].hits(before, ready)
        # Compare absolute times only within one kernel. The server reply
        # marker can occur after the client reads the bytes it just sent.
        during = workers[slot%2].hits(start+free, start+end)
        stalled = witness.hits(before, ready)
        phase = predicted(start+due) if local else None
        fields = ()
        if local:
            if end-due >= TARGET and not phase and not near_minute(start+due):
                crossing(remaining, start+due, start+free, start+sent, x, start+end)
                at_deadline(edge, x, start+due+TARGET, callbacks, start+end, start+stop, gap)
            fields = (before-start-sent, end+start-ready, near_minute(start+due),
                      witness.hits(start+free, start+end))
        reads.append((end-due, free-due, sent-free, end-sent, ready-before, transfer, queue, io,
                      gap, during, contacted, stalled, phase, predicted(before), *fields))
    check(checked == row["CHURN"]["ttl_reads"] and missing == row["GET_MISS"]["samples"], "TTL count")
    check(len(reads) == N and [sum(c) for c in zip(*sets)] ==
          [row["SET_SUM"][key] for key in ("dispatch_ns","rtt_ns","elapsed_ns")], "wrong SET cost")
    check(sum(v[0] for v in reads) == row["GET_SUM"]["elapsed_ns"] and
          sum(v[1] for v in reads) == row["DISPATCH"]["blocked_ns"] and
          sum(v[2] for v in reads) == row["DISPATCH"]["other_ns"] and
          sum(v[3] for v in reads) == row["GET_SUM"]["rtt_ns"], "wrong GET cost")
    check(all(sum(v[0] >= TARGET for v in reads[i*13600:(i+1)*13600]) == w["late"]
              for i,w in enumerate(row["windows"])), "wrong late reads")
    result = costs(reads, local)
    if local:
        result["crossings"] = remaining
        result["edges"] = edge
        milestones = [t for x in samples for t in x[5:13] if t]
        milestones.extend(start+t for x in commands for t in x[1:3])
        milestones.sort()
        result["baseline"] = replay_silence(commands, start, [], LIMIT)
        server["client"]["quiet"] = silences(both, first, last, milestones, commands, start)
        if monitored:
            server["all"]["quiet"] = silences(both+[clock], first, last, milestones, commands, start)
    return dict(**result, server=server, witness=obs, first=first, last=last,
                workers=[segments(w.items) for w in workers], verified=checked,
                request_trace=sha256(raw).hexdigest(), phase_trace=sha256(phases).hexdigest())


COSTS = ("elapsed","prior","dispatch","rtt","admit_ready","transfer","queue","io","poll_gap")


def costs(reads, local):
    def cohort(part):
        cols = list(zip(*part))
        return dict(n=len(part), late=sum(t >= TARGET for t in cols[0]),
                    extreme=sum(t >= ORIGINAL for t in cols[0]),
                    prior_extreme=sum(t >= ORIGINAL for t in cols[1]),
                    worker=sum(cols[9]), owner=sum(cols[10]), spare=sum(cols[11]),
                    p99_ns={key:p99(v) for key,v in zip(COSTS, cols)},
                    total_ns={key:sum(v) for key,v in zip(COSTS, cols)})
    ranked = sorted(reads, key=lambda x:x[0], reverse=True)
    tail = ranked[:N//100]
    inputs = [r for r in reads if r[13]]
    answer = dict(full=cohort(reads), tail=cohort(tail), admitted=cohort(inputs))
    if local:
        # Partition every GET with both predictions frozen. Never remove
        # these intervals from the reported p99 or acceptance count.
        minute = [v for v in reads if v[16]]
        answer.update(inside=cohort([r for r in reads if r[12]]),
                      outside=cohort([r for r in reads if not r[12]]),
                      minute=cohort(minute) if minute else None,
                      periodic=cohort([r for r in reads if not r[16] and r[12]]),
                      rest=cohort([r for r in reads if not r[16] and not r[12]]),
                      tail_split=[sum(v[j] for v in tail) for j in (14,4,15)],
                      spare_late=sum(v[0]>=TARGET and v[17] for v in reads))
    return answer


def collect(path, place, mode):
    r = json.loads((path/"verified").read_text())
    check(path.name == r["case"], "wrong capture")
    r["log"] = sha256((path/"client").read_bytes()).hexdigest()
    if mode != "plain":
        r["progress"] = trace(r, path, place=="linux", mode=="clock")
        if place == "linux":
            with (path/"client").open() as stream:
                r["train"] = examine(stream,"64000/3",2000,2)
    return r


def verify_silences(row):
    a = row["progress"]
    base = a["baseline"]
    check(base == dict(count=0, removed_ns=0, p99_ns=row["GET"]["p99_ns"],
                       max_ns=row["GET"]["max_ns"], extreme=a["full"]["extreme"],
                       late=a["full"]["late"]), "unmodified replay changed GETs")
    for kind in ("client", "all"):
        if kind not in a["server"]:
            continue
        joint = a["server"][kind]
        quiet = joint["quiet"]
        spans = quiet["intervals"]
        Gaps(spans)
        check(len(spans) <= joint["n"] and all(a["first"] <= x <= y-LIMIT <= a["last"]-LIMIT
              for x,y in spans) and sum(y-x for x,y in spans) <= joint["total_ns"],
              "invalid replay gaps")
        prev = base
        for variant, limit in (("long", FLOOR), ("all", LIMIT)):
            lengths = [y-x for x,y in spans if y-x >= limit]
            s = quiet[variant]
            check(s["count"] == len(lengths) and (limit != FLOOR or len(lengths) <= joint["ms"]) and
                  prev["removed_ns"] <= s["removed_ns"] <= 20*sum(lengths) and
                  0 <= s["extreme"] <= s["late"] <= N and 0 <= s["p99_ns"] <= s["max_ns"] and
                  all(s[k] <= prev[k] for k in ("late", "extreme", "p99_ns", "max_ns")) and
                  (s["p99_ns"] >= ORIGINAL) == (s["extreme"] > N//100) and
                  (lengths or s == base), "invalid quiet replay totals")
            prev = s


def verify_progress(r, local, monitored):
    a = r["progress"]
    check(a["first"] < a["last"] and len(a["workers"]) == 2 and
          all(len(bytes.fromhex(a[k])) == 32 for k in ("request_trace","phase_trace")) and
          a["verified"] == r["CHURN"]["ttl_reads"], "bad recording headers")
    check(bool(a["witness"]) == monitored, "clock coverage")
    server = a["server"]
    check(len(server["owners"]) == 4 and
          all(sum(o[k] for o in server["owners"]) == server["phases"][k] >= server["active"][k]
              for k in ("n","slow","low","predicted","witness")), "incorrect owner totals")
    for item in [*a["workers"], server["phases"], server["active"], *server["owners"],
                 *([a["witness"]] if monitored else [])]:
        check(all(0 <= item.get(k,0) <= item["n"] for k in ("slow","low","predicted","witness")) and
              (item["max_ns"] >= FLOOR) == bool(item["slow"]) and
              (item["max_ns"] >= LIMIT) == bool(item["n"]), "impossible gap counts")
    for k in ("common","spare","client","all"):
        check((k in server) == (k == "common" or k == "spare" and monitored or
              k == "client" and local or k == "all" and local and monitored), "wrong clock domains")
        if k not in server:
            continue
        joint = server[k]
        check(0 <= joint["minute"] <= joint["ms"] <= joint["n"] and
              0 <= joint["duration_ns"] <= joint["total_ns"] <= server["common"]["total_ns"] and
              (joint["duration_ns"] >= FLOOR) == bool(joint["ms"]) and
              (joint["duration_ns"] >= LIMIT) == bool(joint["n"]) and
              (a["first"] <= joint["begin"] <= a["last"]-joint["duration_ns"] if joint["n"] else
               joint["begin"] == joint["total_ns"] == joint["recorded"] == 0),
              "bad simultaneous progress totals")
        bounds = joint["bounds"]
        if joint["n"]:
            check(len(bounds) == {"common":4,"client":6,"spare":5,"all":7}[k] and
                  max(a["first"],max(v[0] for v in bounds)) == joint["begin"] and
                  min(a["last"],min(v[1] for v in bounds)) == joint["begin"]+joint["duration_ns"] and
                  all(v[2]>=0 for v in bounds), "unsubstantiated common gap")
        else:
            check(not bounds, "unexpected clock bounds")

    full, tail = a["full"], a["tail"]
    check(full["n"] == N and tail["n"] == N//100 and
          full["late"] == sum(w["late"] for w in r["windows"]) and
          full["p99_ns"]["elapsed"] == r["GET"]["p99_ns"] and
          full["p99_ns"]["rtt"] == r["GET"]["rtt_p99_ns"] and
          full["total_ns"]["elapsed"] == r["GET_SUM"]["elapsed_ns"] and
          tail["extreme"] == min(tail["n"], full["extreme"]) and
          tail["late"] == min(tail["n"], full["late"]), "different GET sample")
    def check_cohort(g):
        check(0 <= g["prior_extreme"] <= g["extreme"] <= g["late"] <= g["n"] <= N and
              max(g["spare"],g["worker"],g["owner"]) <= g["n"] and
              min(g["spare"],g["worker"],g["owner"]) >= 0 and
              (monitored or not g["spare"]), "invalid subset")
        c = g["total_ns"]
        check(set(c) == set(g["p99_ns"]) == set(COSTS) and min(c.values()) >= 0 and
              c["elapsed"] == c["prior"]+c["dispatch"]+c["rtt"] and
              c["elapsed"] <= full["total_ns"]["elapsed"] and
              c["admit_ready"] >= c["io"]+c["queue"] and c["rtt"] >= c["poll_gap"] and
              (g["p99_ns"]["elapsed"] >= ORIGINAL) == (g["extreme"] > g["n"]//100) and
              (g["p99_ns"]["elapsed"] >= TARGET if g["late"] > g["n"]//100 else
               g["p99_ns"]["elapsed"] <= LAST_ON_TIME_BIN), "incorrect timing totals")
    for v in (full, tail, a["admitted"]):
        check_cohort(v)
    for k in ("inside", "outside", "minute", "periodic", "rest", "crossings", "tail_split", "spare_late", "baseline", "edges"):
        check((k in a) == local, "foreign absolute clock")
    check(("train" in r) == local, "unexpected clock fit")
    if local:
        verify_silences(r)
        verify_edges(a)
        count, stages = a["rest"]["late"], a["crossings"]
        check(set(stages) == set(STAGES) and sum(x["first"] for x in stages.values()) == count and
              all(0 <= x["first"] <= count and 0 <= x["alone"] <= count and x["alone"]*TARGET <= x["ns"]
                  for x in stages.values()) and
              count*TARGET <= sum(x["ns"] for x in stages.values()) <= a["rest"]["total_ns"]["elapsed"] and
              stages["prior"]["first"] == stages["prior"]["alone"], "unbalanced deadline crossings")
        part = r["train"]
        check(part["period_us"] == "64000/3" and part["window_us"] == 2000 and part["training_seconds"] == 2
              and 0 <= part["start_ns"] < 64000000/3 and
              0 < part["train_hits"] <= part["train_misses"] == sum(w["late"] for w in r["windows"][:2]) and
              part["test"]["late"] == full["late"]-part["train_misses"] and part["test"]["n"] == 136000 and
              all(part["inside"][k]+part["outside"][k] == part["test"][k] for k in ("late","n")),
              "invalid prediction interval")
        check(min(a["tail_split"]) >= 0 and a["tail_split"][1] == tail["total_ns"]["admit_ready"]
              and sum(a["tail_split"]) == tail["total_ns"]["rtt"] and 0 <= a["spare_late"] <= full["late"]
              and (monitored or a["spare_late"] == 0), "unbalanced local timing")
        for keys in (("inside","outside"), ("minute","periodic","rest")):
            parts = [a[k] for k in keys if a[k] is not None]
            for part in parts:
                check_cohort(part)
            check(all(sum(q[k] for q in parts) == full[k] for k in (
                "n","late","extreme","prior_extreme","worker","spare","owner")) and
                all(sum(q["total_ns"][k] for q in parts) == full["total_ns"][k] for k in COSTS),
                "partition lost GETs")


def verify_workload(r, case, place, *, pipeline_depth=None, rate=RATE):
    check(r["case"] == case and r["status"] == 0 and
          r["client_system"] == ("Linux" if place == "linux" else "Darwin") and
          all(len(bytes.fromhex(r[k])) == 32 for k in ("binary","log","client_binary")),
          "invalid case or client")
    plan = dict(keys=KEYS, max_value_bytes=8192, clients=20, rate=rate, seconds=SECONDS,
                capacity=1, mixed_records=1, max_key_bytes=256, write_keys=KEYS, churn_ms=100,
                windows=1, poll_workers=2)
    if pipeline_depth is None:
        plan["poll_gaps"] = 1
    elif pipeline_depth:
        plan["pipeline_depth"] = pipeline_depth
    check(r["plan"] == plan, "changed workload")
    m = r["info"]
    check(m["shards"] == 4 and m["durability"] == "durable" and m["group_sets"] == 8 and
          not any(m[k] for k in ("cache_mib","rejected_commands","storage_refusals")) and
          all(m[k] == 1 for k in ("ring","native_mtls","pace_groups","async_expiry","pack_reclaim",
                                  "scale_reclaim","async_reclaim","async_writes")) and
          m["ring_start_pct"] == 93 and m["checkpoints"] > 0 and
          r["reopened"] >= m["commit_generations"] and r["checked"] == KEYS and
          r["written"] >= m["pages_written"]*4096, "wrong storage profile or recovery")
    gets,sets = rate*17//20,rate*3//20
    check(rate%20 == 0 and len(r["windows"]) == SECONDS and r["GET"]["samples"] == gets*SECONDS and
          r["SET"]["samples"] == sets*SECONDS and r["LOAD"]["completed"] == rate*SECONDS and
          r["CAPACITY"]["offered"] == rate*SECONDS and not r["CAPACITY"]["refused"] and
          all((w["second"], w["gets"], w["sets"]) == (i,gets,sets) for i,w in enumerate(r["windows"],1)),
          "wrong schedule or incomplete replies")
    events, _, digest = replay(r)
    check(digest == r["digest"] and events == r["model"], "incorrect ledger")


def verify(rows, pilot):
    check(len(rows) == len(cases(pilot)), "wrong trial count")
    for r,(case,place,mode) in zip(rows,cases(pilot),strict=True):
        verify_workload(r, case, place)
        check(("progress" in r) == bool(r["expiry_watch"]) == (mode != "plain"), "wrong instrumentation")
        if mode != "plain":
            verify_progress(r, place=="linux", mode=="clock")


def table(rows):
    yield "| Run | Client | Recording | GET p99 ms | RTT p99 ms | Pending at 12 s | Drain ms | ≥250 µs |"
    yield "|---:|---|---|---:|---:|---:|---:|---:|"
    for r in rows:
        _, _, n, place, mode = r["case"].split("-")
        g,l = r["GET"],r["LOAD"]
        yield (f"| {n} | {place} | {mode} | {g['p99_ns']/1e6:,.3f} | {g['rtt_p99_ns']/1e6:.3f} | "
               f"{COUNT-l['in_window']:,} | {l['drain_ns']/1e6:,.3f} | {sum(w['late'] for w in r['windows']):,} |")


def partitions(rows):
    yield "| Run | Minute | Short period | Remaining | Short p99 µs | Remaining p99 µs |"
    yield "|---:|---:|---:|---:|---:|---:|"
    for n,r in enumerate(rows,1):
        if r["client_system"] != "Linux" or "progress" not in r:
            continue
        p = r["progress"]
        parts = [p[k] for k in ("minute","periodic","rest")]
        counts = " | ".join(f"{p['late']:,} / {p['n']:,}" if p else "0 / 0" for p in parts)
        times = " | ".join(f"{v['p99_ns']['elapsed']/1e3:,.1f}" for v in parts[1:])
        yield f"| {n} | {counts} | {times} |"


def deadlines(rows):
    yield "| Run | Prior | Dispatch | Admission | Inbound | Queue | Prepare | I/O | Result | Reply | I/O alone ≥250 µs |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for n,r in enumerate(rows,1):
        if "crossings" in r.get("progress", {}):
            values = r["progress"]["crossings"]
            hits = " | ".join(f"{values[k]['first']:,}" for k in STAGES)
            yield f"| {n} | {hits} | {values['io']['alone']:,} |"


def edges(rows):
    yield "| Run | No slow read | Ambiguous | Gap <50 µs | 50 to <250 µs | ≥250 µs | In long gap | Release | Handoff | Send | Verification | In long client gap |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for n,r in enumerate(rows,1):
        if "edges" in r.get("progress", {}):
            durations = r["progress"]["edges"]
            keys = ("no_slow", "ambiguous", "frequent", "middle", "long", "inside",
                    "release", "receive", "send", "verification", "poll_long")
            hits = " | ".join(f"{durations[k]:,}" for k in keys)
            yield f"| {n} | {hits} |"


def contributions(rows):
    yield "| Run | Previous reply | Other dispatch | Round trip | Server admission to ready | Worker steps | Low CPU bound |"
    yield "|---:|---:|---:|---:|---:|---:|---:|"
    for n,r in enumerate(rows,1):
        if "progress" not in r:
            continue
        a = r["progress"]
        tail = a["tail"]
        times = " | ".join(f"{tail['total_ns'][k]/tail['n']/1e3:,.1f}"
                           for k in ("prior","dispatch","rtt","admit_ready"))
        yield (f"| {n} | {times} | {sum(w['n'] for w in a['workers']):,} | "
               f"{sum(w['low'] for w in a['workers']):,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    rows = ([collect(args.collect/case, place, mode) for case,place,mode in cases(args.pilot)] if args.collect
            else list(map(json.loads, args.results.read_text().splitlines())))
    verify(rows, args.pilot)
    if args.collect:
        for record in rows:
            print(json.dumps(record, separators=(",", ":")))
    else:
        for report in (table, partitions, deadlines, edges, contributions):
            print("\n".join(report(rows)))
            print()
