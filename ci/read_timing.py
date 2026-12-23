# SPDX-License-Identifier: BUSL-1.1
"""Match one NVMe/TCP read to its target, completion polls and foreground GET."""
import argparse
from array import array
from bisect import bisect_left, bisect_right
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import struct
import sys

from cycle_ledger import layout, requests
from durable_report import check
from guest_period import BASE, MINUTE, near_minute, predicted
from endpoint_trial import SAMPLE, cases, KEYS, TARGET_SIZE, POLL_SIZE
from expiry_decisions import event, MISSES
from step_report import COUNT, N, TICK, TARGET, ORIGINAL, p99, threads, owners, verify_workload

HEADER = struct.Struct("<4Q")
READ = struct.Struct("<6Q")
# Bound the part of waiting after target completion until the first
# subsequent poll. Once inside a poll, the callback may arrive in that
# same poll, in which case there is no intervening poll start.
STAGES = ("prior", "dispatch", "admission", "owner", "outbound", "target",
          "next_poll", "delivery", "consume", "result", "reply")


SET_STAGES = ("s_admit","s_issue","s_prepare","s_data","s_flush","s_descriptor","s_final","s_reply")
REDUCTIONS = ("sets","target","next_poll","command",*SET_STAGES,"s_commit","s_inbound","s_queue",
              "s_earlier","s_other","s_phase")


class Coverage:
    """Union of half-open intervals on one owner, with exact partial overlaps."""

    def __init__(self, intervals):
        self.starts, self.ends = [], []
        for a,b in sorted(intervals):
            check(a <= b, "negative coverage")
            if a == b:
                continue
            if self.ends and a <= self.ends[-1]:
                self.ends[-1] = max(b, self.ends[-1])
            else:
                self.starts.append(a)
                self.ends.append(b)

    def within(self, a, b):
        i = bisect_right(self.ends, a)
        while i < len(self.ends) and self.starts[i] < b:
            yield max(a,self.starts[i]),min(b,self.ends[i])
            i += 1


def split_wait(a, b, commits, phases):
    active = sum(y-x for x,y in commits.within(a,b))
    long = both = 0
    for start,end in phases.within(a,b):
        long += end-start
        both += sum(y-x for x,y in commits.within(start,end))
    return active-both, long-both, both, b-a-active-long+both


def set_costs(x, sent, finish):
    points = (sent,*x[5:12],finish)
    parts = tuple(b-a for a,b in zip(points,points[1:]))
    check(min(parts) >= 0 and sum(parts) == finish-sent, "unordered SET stages")
    dequeued = x[16] or x[5]
    check(x[5] <= dequeued <= x[6], "unordered owner transfer")
    return (*parts,x[11]-x[7],dequeued-x[5],x[6]-dequeued)


def index(raw, delayed, *, set_pages=None):
    version, n, complete, every = HEADER.unpack_from(raw)
    controllers = 4 if set_pages is not None else 1
    sectors = set_pages if set_pages is not None else 16384
    check(version == (2 if set_pages is not None else 1) and every == (256 if delayed else 0) and 0 < complete <= n and
          HEADER.size+n*READ.size == len(raw) <= TARGET_SIZE, "bad target recording")
    by_id = defaultdict(list)
    previous = finished = 0
    for i,(qid,cid,lba,blocks,begin,end) in enumerate(READ.iter_unpack(memoryview(raw)[HEADER.size:]),1):
        key = qid,cid
        check(qid < 16*controllers and qid % 16 and cid < 4096 and blocks and lba+blocks <= sectors and
              0 < begin and previous <= begin and (not end or begin <= end) and
              (not by_id[key] or 0 < by_id[key][-1][1] <= begin), "invalid command or overlapping CID reuse")
        held = bool(every and i%every == 0)
        if held and end:
            check(end-begin >= 350000, "missing target control delay")
        by_id[key].append((begin,end,lba,blocks,i,held))
        finished += bool(end)
        previous = begin
    check(finished == complete, "unbalanced target completions")
    return by_id, n, complete


def match(interval, times, data, seen):
    qid,cid,lba,blocks,issue,callback,offset,n = data
    i = bisect_left(interval, (issue,))
    check(i < len(interval) and n > 0 and offset+n <= len(times), "missing execution or poll interval")
    begin,end,sector,width,ordinal,held = interval[i]
    check(ordinal not in seen and (lba,blocks) == (sector,width) and
          issue <= begin <= end <= callback and
          (i+1 == len(interval) or interval[i+1][0] >= callback), "unmatched or reused target command")
    seen.add(ordinal)
    check(issue <= times[offset] <= times[offset+n-1] <= callback and
          (not offset or times[offset-1] <= issue) and
          (offset+n == len(times) or times[offset+n] >= callback), "wrong poll slice")
    j = bisect_left(times, end, offset, offset+n)
    # If all polls began earlier, the callback ran inside the last of them.
    poll = times[j] if j < offset+n else end
    return (issue, begin, end, poll, callback), held, offset+n-j


def summary(values):
    return dict(n=len(values), late=sum(v >= TARGET for v in values),
                extreme=sum(v >= ORIGINAL for v in values), p99_ns=p99(values),
                max_ns=max(values, default=0), total_ns=sum(values))


def record(folder, row, delayed):
    hashes = {}
    def load(name):
        raw = (folder/name).read_bytes()
        hashes[name] = sha256(raw).hexdigest()
        return raw

    origin = row["schedule_ns"]
    commands, _ = threads(load("client"), origin)
    check(hashes["client"] == row["log"], "client hash")
    samples = [None]*COUNT
    for x in SAMPLE.iter_unpack(load("reads")):
        j = x[1]*20+x[0]-1
        check(0 <= j < COUNT and samples[j] is None, "duplicate slot")
        samples[j] = x
    check(all(samples), "incomplete requests")
    first = min(x[5] for x in samples)
    last = max(x[12] for x in samples)
    marks_by_owner, slow_reads = owners(load("phases.bin"), first, last)
    progress = [Coverage((a,b) for a,b,*_ in owner) for owner in marks_by_owner]
    publications = [Coverage((x[7],x[11]) for x in samples if x[2] == 2 and x[4] == i) for i in range(4)]
    queue = [0]*4
    slow = [set((a,b,c) for a,b,c,_,_ in group) for group in slow_reads]
    histories = []
    for owner in range(4):
        t = array("Q",load(f"polls{owner}"))
        if sys.byteorder != "little":
            t.byteswap()
        check(0 < len(t)*8 < POLL_SIZE and all(b >= a for a,b in zip(t,t[1:])), "bad poll file")
        histories.append(t)
    reads, total, complete = index(load("target"), delayed)
    seen = set()
    routes, pending, sequence = layout(KEYS), {}, [0]*20
    current = [set() for _ in range(4)]
    misses = checked = delays = polls = 0
    poll_classes = [0]*3
    linked, inline, injection, outside = [], [], [], []
    issued = []
    windows = {key:[] for key in ("minute","short","rest")}
    long_blocked = 0
    for j,(x,(key,write),cmd) in enumerate(zip(samples,requests(KEYS,COUNT),commands,strict=True)):
        kind = event(x[:25], j, write, routes[key])
        put, sent, finish, stop, gap = cmd
        due = origin+j*TICK
        free = max(sequence[j%20],due)
        sent += origin
        finish += origin
        check(put == write and free <= sent <= x[5] <= x[11] <= finish and
              sent <= origin+stop-gap < origin+stop <= finish, "wrong local exchange")
        sequence[j%20] = finish
        if not x[7] or put:
            check(not any(x[25:]), "wrong read tag")
        if put:
            if kind == "timed_set":
                pending[key] = x[22]
            else:
                pending.pop(key,None)
            owner = x[4]
            spans = split_wait(x[16] or x[5], x[6], publications[owner], progress[owner])
            covered, slow_phase, both, neither = spans
            queue = [t+v for t,v in zip(queue,spans)]
            issued.append((True, finish-free, finish-sent, 0, 0, 0, *set_costs(x, sent, finish),
                           covered+both, slow_phase+neither, slow_phase+both))
            continue
        window = "minute" if near_minute(due) else "short" if predicted(due) else "rest"
        windows[window].append(finish-due)
        long_blocked += free-due >= ORIGINAL
        if key in pending:
            check((kind in MISSES) == (x[21] >= pending[key]) and
                  (not kind.startswith("planned") or x[22] == pending[key]), "expiry mismatch")
            checked += 1
            misses += kind in MISSES
        else:
            check(kind not in MISSES and not x[22], "untimed GET expired")
        if not x[7]:
            inline.append(finish-due)
            issued.append((False,finish-free,0,0,0,0))
            continue
        owner = x[4]
        qid, cid = x[25:27]
        current[owner].add(qid)
        marks,held,after = match(reads.get((qid,cid),()), histories[owner],x[25:],seen)
        arm,begin,end,poll,cb = marks
        check(x[20] <= arm <= x[7] <= cb <= x[8], "read outside GET")
        if cb-arm >= TARGET:
            check((arm,cb,x[-1]) in slow[owner], "owner command not recorded")
        points = (due,free,sent,x[5],*marks,x[8],x[11],finish)
        costs = tuple(b-a for a,b in zip(points,points[1:]))
        check(len(costs) == len(STAGES) and min(costs) >= 0 and sum(costs) == finish-due,
              "unbalanced GET stages")
        linked.append(costs)
        if window == "rest":
            outside.append(costs)
        issued.append((False,finish-free,0,end-begin,poll-end,cb-arm))
        polls += x[-1]
        poll_classes[min(after,2)] += 1
        if held:
            injection.append(end-begin)
            delays += 1
    check(all(len(ids)==1 for ids in current) and len(set.union(*current))==4 and
          len(linked)+len(inline)==N and checked==row["CHURN"]["ttl_reads"] and
          misses==row["GET_MISS"]["samples"], "coverage or expiry")
    totals = [sum(v) for v in linked]
    def crossings(values):
        first_late = dict.fromkeys(STAGES,0)
        for costs in values:
            cost = 0
            for name,value in zip(STAGES,costs):
                cost += value
                if cost >= TARGET:
                    first_late[name] += 1
                    break
        return first_late
    return dict(hashes=hashes, reads=total, complete=complete, matched=summary(totals), inline=summary(inline),
                queues=[next(iter(ids)) for ids in current], verified=checked, misses=misses,
                injected=delays, min_injected_ns=min(injection,default=0), polls=polls,
                poll_slices=[len(t) for t in histories], after=poll_classes,
                stages={k:summary(v) for k,v in zip(STAGES,zip(*linked),strict=True)},
                outside=dict(n=len(outside), first=crossings(outside),
                             target=summary([v[5] for v in outside]), next_poll=summary([v[6] for v in outside])),
                first=crossings(linked), command=summary([sum(v[4:8]) for v in linked]),
                windows={k:summary(v) for k,v in windows.items()}, blocked=long_blocked,
                queue=queue, queued_ns=sum(v[REDUCTIONS.index("s_queue")+2] for v in issued if v[0]),
                replay=replay(issued, commands))


def replay(issued, commands=None):
    # Rebuild each lane from an idle start. The workload and SET outcomes
    # are frozen. Change one interval only, without double-counting queueing.
    result = {}
    check(all(len(entry) == (len(REDUCTIONS)+2 if entry[0] else 6) for entry in issued),
          "incomplete exchange costs")
    for k,mode in enumerate(("original",*REDUCTIONS),1):
        last = [0]*20
        times = []
        for j,entry in enumerate(issued):
            due = j*TICK
            removed = entry[k] if 1 < k < len(entry) else 0
            check(0 <= removed <= entry[1], "replay exceeds service interval")
            end = max(last[j%20],due)+entry[1]-removed
            if k == 1 and commands is not None:
                check(end == commands[j][2], "baseline replay changed a reply")
            last[j%20] = end
            if not entry[0]:
                times.append(end-due)
        result[mode] = summary(times)
    return result


def collect(folder, mode):
    row = json.loads((folder/"verified").read_text())
    row["log"] = sha256((folder/"client").read_bytes()).hexdigest()
    if mode != "plain":
        row["timing"] = record(folder,row,mode=="delay")
    return row


def verify_summary(data):
    n, late, extreme = [data[k] for k in ("n","late","extreme")]
    check(all(type(x) is int and x >= 0 for x in data.values()) and
          extreme <= late <= n and data["p99_ns"] <= data["max_ns"] <= data["total_ns"] and
          data["total_ns"] <= n*data["max_ns"] and data["total_ns"] >= late*TARGET and
          (data["max_ns"] >= TARGET) == bool(late) and
          (data["max_ns"] >= ORIGINAL) == bool(extreme) and
          (data["p99_ns"] >= ORIGINAL) == (extreme > n//100), "invalid latency summary")


def verify_timing(row, delayed):
    a = row["timing"]
    n = a["matched"]["n"]
    check(a["hashes"]["client"] == row["log"] and
          set(a["hashes"]) == {"client","reads","phases.bin","target","polls0","polls1","polls2","polls3"} and
          all(len(bytes.fromhex(d)) == 32 for d in a["hashes"].values()), "invalid raw evidence")
    check(0 < n <= a["complete"] <= a["reads"] <= 1<<21 and
          len(a["queues"]) == len(set(a["queues"])) == 4 and all(0 < n < 16 for n in a["queues"]) and
          len(a["poll_slices"]) == 4 and all(0 < p*8 < POLL_SIZE for p in a["poll_slices"]) and
          a["polls"] >= max(n,sum(a["poll_slices"])) and sum(a["after"]) == n and
          len(a["after"]) == 3 and min(a["after"]) >= 0, "missing owners or polls")
    check(a["misses"] == row["GET_MISS"]["samples"] and a["verified"] == row["CHURN"]["ttl_reads"] and
          a["inline"]["n"]+n == N, "read coverage")
    check((a["min_injected_ns"] >= 350000 and 0 < a["injected"] <= a["reads"]//256) if delayed else
          a["injected"] == a["min_injected_ns"] == 0, "wrong target delay")
    check(set(a["windows"]) == {"minute","short","rest"} and
          set(a["replay"]) == {"original",*REDUCTIONS} and
          set(a["stages"]) == set(STAGES) == set(a["first"]), "incomplete breakdown")
    rest = a["outside"]
    check(0 < rest["n"] <= min(a["windows"]["rest"]["n"],n) and
          set(rest["first"]) == set(STAGES) and
          sum(rest["first"].values()) <= a["windows"]["rest"]["late"] and
          all(0 <= v <= a["first"][k] for k,v in rest["first"].items()), "invalid outside intervals")
    for k in ("target","next_poll"):
        verify_summary(rest[k])
        check(rest[k]["n"] == rest["n"] and rest[k]["total_ns"] <= a["stages"][k]["total_ns"]
              and rest[k]["late"] <= a["stages"][k]["late"], "invalid outside timing")
    stages, base = a["stages"], a["replay"]["original"]
    for s in (a["matched"], a["inline"], a["command"], *stages.values(),
              *a["windows"].values(), *a["replay"].values()):
        verify_summary(s)
    for k in ("n","late","extreme","total_ns"):
        check(base[k] == a["matched"][k]+a["inline"][k] == sum(s[k] for s in a["windows"].values()),
              "unbalanced request counts")
    check(a["command"]["n"] == n and a["command"]["total_ns"] == sum(stages[k]["total_ns"] for k in STAGES[4:8])
          and a["matched"]["total_ns"] == sum(s["total_ns"] for s in stages.values()) and
          all(s["n"] == n for s in stages.values()) and stages["target"]["late"] >= a["injected"] and
          min(a["first"].values()) >= 0 and sum(a["first"].values()) == a["matched"]["late"] and
          a["first"]["prior"] == stages["prior"]["late"], "invalid stage costs")
    check(base["p99_ns"] == row["GET"]["p99_ns"] and base["max_ns"] == row["GET"]["max_ns"] and
          base["total_ns"] == row["GET_SUM"]["elapsed_ns"] and
          base["late"] == sum(w["late"] for w in row["windows"]) and 0 <= a["blocked"] <= base["extreme"],
          "baseline failed")
    check(len(a["queue"]) == 4 and min(a["queue"]) >= 0 and
          sum(a["queue"]) == a["queued_ns"], "incorrect SET wait split")
    for mode,s in a["replay"].items():
        floor = a["replay"]["command"] if mode in ("target","next_poll") else s
        if mode in SET_STAGES or mode == "s_commit":
            floor = a["replay"]["sets"]
        if mode in SET_STAGES[3:7]:
            floor = a["replay"]["s_commit"]
        if mode in ("s_inbound","s_queue"):
            floor = a["replay"]["s_issue"]
        if mode in ("s_earlier","s_other","s_phase"):
            floor = a["replay"]["s_queue"]
        check(s["n"] == N and all(floor[k] <= s[k] <= base[k] for k in s), "invalid replay")


def verify(rows, pilot=False, paired=False):
    check(not (pilot and paired) and len(rows) == len(cases(pilot,paired)), "wrong run count")
    binaries = {}
    for i,(r,(case,mode)) in enumerate(zip(rows,cases(pilot,paired),strict=True)):
        verify_workload(r, case, "linux")
        flags = mode != "plain"
        check(("timing" in r) == bool(r["expiry_watch"]) == flags and not r["info"]["share_gets"]
              and r["info"]["read_depth"] == 8 and len(bytes.fromhex(r["target_binary"])) == 32,
              "wrong read configuration")
        identity = (r["binary"],r["client_binary"],r["target_binary"])
        check(binaries.setdefault(mode,identity) == identity, "build changed during comparison")
        if flags:
            verify_timing(r,mode=="delay")
        check(("center" in r) == paired, "wrong schedule type")
        if paired:
            check(r["center"] == rows[0]["center"]+i*MINUTE//2 and (rows[0]["center"]-BASE)%MINUTE == 0 and
                  4*10**9 <= r["center"]-r["schedule_ns"] <= 8*10**9, "incorrect alignment")
            if flags:
                check(r["timing"]["windows"]["minute"]["n"] == (27200 if i%2==0 else 0),
                      "wrong minute population")


def tag(row):
    return row["case"].split("-")[-2]


def table(rows):
    yield "| Run | Build | Center s | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | Peak backlog |"
    yield "|---:|---|---:|---:|---:|---:|---:|---:|"
    for r in rows:
        center = str(r["center"]//10**9) if "center" in r else "—"
        yield (f"| {tag(r)} | {r['case'].split('-')[-1]} | {center} | {r['GET']['p99_ns']/1e3:,.1f} | "
               f"{r['GET']['rtt_p99_ns']/1e3:,.1f} | {r['SET']['p99_ns']/1e3:,.1f} | "
               f"{sum(w['late'] for w in r['windows']):,} | {max(w['backlog'] for w in r['windows']):,} |")


def traced(rows):
    for r in rows:
        if "timing" in r:
            yield tag(r),r["timing"]


def costs(rows):
    yield "| Run | Reads | Issue to target | Target | Next poll | Delivery | Consume | Command |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for label,a in traced(rows):
        values = [a["stages"][k] for k in STAGES[4:9]]+[a["command"]]
        times = " | ".join(f"{s['p99_ns']/1e3:,.1f}" for s in values)
        yield f"| {label} | {a['matched']['n']:,} | {times} |"


def deadlines(rows):
    yield "| Run | Prior | Dispatch | Admission | Owner | Outbound | Target | Poll | Delivery | Consume | Result | Reply |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for label,a in traced(rows):
        counts = " | ".join(f"{a['first'][k]:,}" for k in STAGES)
        yield f"| {label} | {counts} |"


def windows(rows):
    yield "| Run | Minute misses | Short misses | Other misses | Other p99 µs | Other target µs | Other next poll µs |"
    yield "|---:|---:|---:|---:|---:|---:|---:|"
    for label,a in traced(rows):
        bins = a["windows"]
        counts = " | ".join(f"{bins[k]['late']:,} / {bins[k]['n']:,}" for k in ("minute","short","rest"))
        times = " | ".join(f"{s['p99_ns']/1e3:,.1f}" for s in
                           (bins["rest"], a["outside"]["target"], a["outside"]["next_poll"]))
        yield f"| {label} | {counts} | {times} |"


def writes(rows):
    yield "| Run | Observed | Admission | Inbound | Queue | Prepare | Data | Flush | Descriptor | Final | Reply | Commit |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for label,a in traced(rows):
        keys = ("original","s_admit","s_inbound","s_queue",*SET_STAGES[2:],"s_commit")
        times = " | ".join(f"{a['replay'][k]['p99_ns']/1e3:,.1f}" for k in keys)
        yield f"| {label} | {times} |"


def queues(rows):
    yield "| Run | Total wait ms | Commit only | Phase only | Both | Neither | Remove commit overlap | Remove other wait | Remove phase overlap |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for label,a in traced(rows):
        total = a["queued_ns"]
        amounts = " | ".join(f"{n*100/total:.1f}%" if total else "—" for n in a["queue"])
        times = " | ".join(f"{a['replay'][k]['p99_ns']/1e3:,.1f}" for k in ("s_earlier","s_other","s_phase"))
        yield f"| {label} | {total/1e6:,.1f} | {amounts} | {times} |"


def alternatives(rows):
    yield "| Run | Observed | Zero target | Zero poll wait | Zero command | Zero SET RTT | ≥47.186 ms | Prior ≥47.186 ms |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for label,a in traced(rows):
        times = " | ".join(f"{a['replay'][k]['p99_ns']/1e3:,.1f}"
                           for k in ("original","target","next_poll","command","sets"))
        yield f"| {label} | {times} | {a['replay']['original']['extreme']:,} | {a['blocked']:,} |"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    group = cli.add_mutually_exclusive_group()
    group.add_argument("--pilot", action="store_true")
    group.add_argument("--paired", action="store_true")
    args = cli.parse_args()
    rows = ([collect(args.collect/case, mode) for case,mode in cases(args.pilot,args.paired)]
            if args.collect else list(map(json.loads,args.results.read_text().splitlines())))
    verify(rows,args.pilot,args.paired)
    if args.collect:
        for record in rows:
            print(json.dumps(record,separators=(",",":")))
    else:
        for render in (table,costs,deadlines,windows,alternatives,writes,queues):
            print("\n".join(render(rows)))
            print()
