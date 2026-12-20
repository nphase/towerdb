# SPDX-License-Identifier: BUSL-1.1
"""Attribute SET queue time to owner states and replay serial connections."""
import argparse
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path

from cycle_ledger import layout, requests
from durable_report import check
from endpoint_trial import TURN, KEYS, SECONDS
from expiry_decisions import event, MISSES
from guest_period import BASE, MINUTE, near_minute
from queue_clock_trial import cases
from read_timing import Coverage, summary, verify_summary
from step_report import COUNT, N, ORIGINAL, TICK, owners, simultaneous, spare, threads, verify_workload

STATES = ("single", "group", "probe", "stage", "relocate", "retire", "ttl_read", "ttl_write",
          "readers", "maintenance", "ack", "drained", "budget", "next", "other", "dispatch")
MODES = ("observed", "publish", "probe", "stage", "cleanup", "retire", "expiry", "readers", "other",
         "queue", "joint", "joint_min", "joint_max", "joint_queue")
SWITCHES = ("pace_reclaim", "coalesce_reclaim_reads", "reclaim_pause_us", "yield_reclaim",
            "reuse_reclaim_reads", "early_probes", "publish_during_gets", "share_gets")


def partition(x):
    """Split owner arrival to issue, including the path that never enters the queue."""
    arrival, issued = x[16] or x[5], x[6]
    start, depth, turns, *times = x[25:]
    check(len(times) == len(STATES)-1 and x[5] <= arrival <= issued, "invalid owner clock")
    if start:
        check(arrival <= start <= issued and 1 <= depth <= 20 and turns > 0 and
              sum(times) == issued-start, "unbalanced queue clock")
    else:
        check(not any(x[26:]), "unexpected counters for direct SET")
    return (*times, (start or issued)-arrival)


def bounds(clean, overlap, duration):
    # We observe the integral of each state, not the timestamp of every
    # transition. A measured joint gap can overlap at most the shorter
    # interval, and at least the excess of their sum over queue duration.
    check(0 <= clean <= duration and 0 <= overlap <= duration, "invalid joint overlap")
    return max(0,clean-overlap), min(clean,duration-overlap)


def costs(times, quiet, overlap):
    single,group,probe,stage,move,retire,read,write,readers,*other = times
    wait = sum(times)
    clean = move+retire
    low, high = bounds(clean,overlap,wait)
    check(overlap <= quiet, "overlap exceeds joint gap")
    return (0,single+group,probe,stage,clean,retire,read+write,readers,sum(other),wait,
            quiet,quiet+low,quiet+high,quiet+wait-overlap)


def replay(exchanges):
    """Keep the original schedule and rebuild each connection after one reduction."""
    result = {}
    for i,mode in enumerate(MODES):
        last = [0]*20
        times = []
        for j,(write,elapsed,finish,reductions) in enumerate(exchanges):
            due = j*TICK
            removed = reductions[i]
            check(0 <= removed <= elapsed, "replay subtracts unobserved time")
            end = max(last[j%20],due)+elapsed-removed
            check(end <= finish and (i or end == finish), "replay changed baseline")
            last[j%20] = end
            if not write:
                times.append(end-due)
        result[mode] = summary(times)
    return result


def joint(groups, samples, commands, origin, first, last):
    # All four owners, both client workers and the independent CPU must
    # be between marks. Reject intervals containing a request milestone.
    intervals = simultaneous(groups, first, last)
    if not intervals:
        return []
    marks = [t for x in samples for t in x[5:21] if first <= t <= last]
    marks.extend(x[25] for x in samples if x[25])
    marks.extend(origin+t for _,sent,done,stop,gap in commands for t in (sent,done,stop-gap,stop))
    marks.sort()
    return [(a,b) for a,b in intervals if (k := bisect_right(marks,a)) == len(marks) or marks[k] >= b]


def load_clock(folder, row):
    raw = (folder/"witness").read_bytes()
    data = json.loads(raw)
    a = row["schedule_ns"]
    b = a+SECONDS*10**9
    check(data["first"][4] <= a < b <= data["last"][4], "missing independent clock")
    gaps = spare(data)
    slow = [min(y,b)-max(x,a) for x,y,*_ in gaps if min(y,b)-max(x,a) >= 1000000]
    row["clock"] = dict(hash=sha256(raw).hexdigest(), n=len(slow), ns=sum(slow),
                        max_ns=max(slow,default=0), throttled=data["after"][1]-data["before"][1])
    return gaps


def record(folder, row, log, clock):
    origin = row["schedule_ns"]
    commands,workers = threads(log,origin)
    raw = (folder/"turns").read_bytes()
    check(len(raw) == COUNT*TURN.size, "short queue clock")
    samples = [None]*COUNT
    for x in TURN.iter_unpack(raw):
        j = x[1]*20+x[0]-1
        check(0 <= j < COUNT and samples[j] is None, "duplicate slot")
        samples[j] = x
    first = min(x[5] for x in samples)
    last = max(x[12] for x in samples)
    phases = (folder/"phases.bin").read_bytes()
    groups,_ = owners(phases,first,last)
    gaps = joint(groups+[w.items for w in workers]+[clock],samples,commands,origin,first,last) if clock is not None else []
    coverage = Coverage(gaps)
    def overlap(a,b):
        return sum(y-x for x,y in coverage.within(a,b))

    route,deadlines,sequence = layout(KEYS),{},[0]*20
    blocked = extreme = checked = missing = queued = behind = turns = peak = 0
    service = owner_wait = quiet_wait = 0
    totals = [0]*len(STATES)
    exchanges = []
    for j,(x,(key,write),cmd) in enumerate(zip(samples,requests(KEYS,COUNT),commands,strict=True)):
        kind = event(x[:25],j,write,route[key])
        put,sent,finish,stop,gap = cmd
        due = j*TICK
        free = max(sequence[j%20],due)
        check(put == write and free <= sent <= x[5]-origin <= x[11]-origin <= finish and
              sent <= stop-gap < stop <= finish, "wrong local exchange")
        sequence[j%20] = finish
        quiet = overlap(origin+free,origin+finish)
        if write:
            if kind == "timed_set":
                deadlines[key] = x[22]
            else:
                deadlines.pop(key,None)
            parts = partition(x)
            totals = [a+b for a,b in zip(totals,parts,strict=True)]
            queued += bool(x[25])
            behind += x[26] > 1
            turns += x[27]
            peak = max(peak,x[26])
            arrival = x[16] or x[5]
            joint_ns = overlap(arrival,x[6])
            quiet_wait += joint_ns
            owner_wait += x[6]-arrival
            service += finish-sent
            removed = costs(parts,quiet,joint_ns)
        else:
            check(not any(x[25:]), "GET has SET counters")
            blocked += free-due >= ORIGINAL
            extreme += finish-due >= ORIGINAL and near_minute(origin+due)
            if key in deadlines:
                check((kind in MISSES) == (x[21] >= deadlines[key]) and
                      (not kind.startswith("planned") or x[22] == deadlines[key]), "expiry mismatch")
                checked += 1
                missing += kind in MISSES
            else:
                check(kind not in MISSES and not x[22], "untimed GET expired")
            removed = (0,)*(len(MODES)-4)+(quiet,)*4
        exchanges.append((write,finish-free,finish,removed))
    check(service == row["SET_SUM"]["rtt_ns"] and checked == row["CHURN"]["ttl_reads"] and
          missing == row["GET_MISS"]["samples"], "wrong SET cost or deadline checks")
    return dict(raw=sha256(raw).hexdigest(), phases=sha256(phases).hexdigest(),
                queued=queued, behind=behind, peak=peak, turns=turns, wait_ns=owner_wait,
                ns=dict(zip(STATES,totals)), joint_ns=sum(b-a for a,b in gaps), joint=len(gaps),
                joint_ms=sum(b-a >= 1000000 for a,b in gaps),
                joint_minute=sum(b-a >= 1000000 and near_minute(a) for a,b in gaps),
                quiet_wait=quiet_wait, blocked=blocked, minute=extreme, replay=replay(exchanges))


def collect(folder, mode, pilot):
    row = json.loads((folder/"verified").read_text())
    log = (folder/"client").read_bytes()
    row["log"] = sha256(log).hexdigest()
    clock = None if pilot else load_clock(folder,row)
    if mode == "timed":
        row["queue"] = record(folder,row,log,clock)
    return row


def verify_queue(r):
    q = r["queue"]
    check(all(len(bytes.fromhex(q[k])) == 32 for k in ("raw","phases")) and
          0 <= q["behind"] <= q["queued"] <= COUNT-N and q["turns"] >= q["queued"] and
          1 <= q["peak"] <= 20 and (q["peak"] > 1) == bool(q["behind"]),
          "invalid SET counts")
    check(set(q["ns"]) == set(STATES) and min(q["ns"].values()) >= 0 and
          0 < sum(q["ns"].values()) == q["wait_ns"] <= r["SET_SUM"]["rtt_ns"] and
          0 <= q["quiet_wait"] <= min(q["wait_ns"],20*q["joint_ns"]) and
          0 <= q["joint_minute"] <= q["joint_ms"] <= q["joint"] and
          q["joint"]*250000+q["joint_ms"]*750000 <= q["joint_ns"] and
          (near_minute(r["center"]) or not q["joint_minute"]) and
          (q["joint"] > 0) == bool(q["joint_ns"]) and ("clock" in r or q["joint"] == 0),
          "unbalanced wait or joint time")
    table = q["replay"]
    check(set(table) == set(MODES), "missing replay")
    base = table["observed"]
    check(base["p99_ns"] == r["GET"]["p99_ns"] and base["max_ns"] == r["GET"]["max_ns"]
          and base["total_ns"] == r["GET_SUM"]["elapsed_ns"]
          and base["late"] == sum(w["late"] for w in r["windows"])
          and 0 <= q["blocked"] <= base["extreme"] and 0 <= q["minute"] <= base["extreme"]
          and (near_minute(r["center"]) or not q["minute"]), "wrong baseline")
    for mode,s in table.items():
        check(s["n"] == N, "missing reads")
        verify_summary(s)
    for field in base:
        v = {k:s[field] for k,s in table.items()}
        check(all(v["queue"] <= v[k] <= v["observed"] for k in MODES[1:9]) and
              v["cleanup"] <= v["retire"] and v["joint_queue"] <= v["queue"] and
              v["joint_queue"] <= v["joint_max"] <= v["joint_min"] <= min(v["joint"],v["cleanup"]) and
              v["joint"] <= v["observed"], "inconsistent replay bounds")
        if not q["joint"]:
            check(v["observed"] == v["joint"] and v["queue"] == v["joint_queue"] and
                  v["cleanup"] == v["joint_min"] == v["joint_max"], "phantom shared delay")


def verify(rows, pilot=False):
    check(len(rows) == len(cases(pilot)), "wrong comparison length")
    builds = {}
    for i,(r,(case,mode,extra)) in enumerate(zip(rows,cases(pilot),strict=True)):
        verify_workload(r,case,"linux")
        m = r["info"]
        check(m["wide_reclaim"] == bool(extra) and not any(m[k] for k in SWITCHES) and
              m["read_depth"] == 8 and
              ("queue" in r) == bool(r["expiry_watch"]) == (mode == "timed"),
              "wrong instrumentation or policy")
        for j in range(4):
            commits = m[f"reactor_{j}_ring_async_commits"]
            wide = m.get(f"reactor_{j}_ring_wide_commits",0)
            check(0 <= wide <= commits and (wide > 0) == bool(extra) and commits > 0,
                  "missing cleanup")
        identity = r["binary"],r["client_binary"]
        check(builds.setdefault(mode,identity) == identity and
              len(bytes.fromhex(r["target_binary"])) == 32 and r["target_binary"] == rows[0]["target_binary"],
              "build changed during comparison")
        check(r["center"] == rows[0]["center"]+i*MINUTE//2 and (rows[0]["center"]-BASE)%MINUTE == 0 and
              4*10**9 <= r["center"]-r["schedule_ns"] <= 8*10**9, "incorrect alignment")
        check(("clock" in r) != pilot, "wrong witness")
        if not pilot:
            c = r["clock"]
            check(len(bytes.fromhex(c["hash"])) == 32 and c["throttled"] >= 0 and
                  0 <= c["n"]*1000000 <= c["ns"] <= min(c["n"]*c["max_ns"],SECONDS*10**9) and
                  0 <= c["max_ns"] <= c["ns"], "incorrect guest gaps")
        if mode == "timed":
            verify_queue(r)
    if not pilot:
        check(all(a != b for a,b in zip(builds["timed"],builds["plain"])), "identical control")


def results(rows):
    yield "| Run | Server | Phase | Extents | Cleaner commits | CPU gaps ms | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs |"
    yield "|---:|---|---|---:|---:|---:|---:|---:|---:|---:|"
    for i,r in enumerate(rows,1):
        m = r["info"]
        commits = sum(m[f"reactor_{j}_ring_async_commits"] for j in range(4))
        cpu = f"{r['clock']['ns']/1e6:.1f}" if "clock" in r else "—"
        mode = "timed" if "queue" in r else "plain"
        phase = "center" if near_minute(r["center"]) else "offset"
        yield (f"| {i} | {mode} | {phase} | {7 if m['wide_reclaim'] else 4} | {commits:,} | {cpu} | "
               f"{r['GET']['p99_ns']/1e6:.3f} | {r['GET']['rtt_p99_ns']/1e6:.3f} | "
               f"{r['SET']['p99_ns']/1e6:.3f} | {sum(w['late'] for w in r['windows']):,} |")


def waits(rows):
    yield "| Run | Queued SETs | Wait ms | Single | Group | Probe | Stage | Move | Retire | Expiry | Reads | Other |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i,r in enumerate(rows,1):
        if "queue" not in r:
            continue
        q = r["queue"]
        a,b,c,d,e,f,g,h,j,*other = (q["ns"][k] for k in STATES)
        parts = " | ".join(f"{n*100/q['wait_ns']:.1f}%" for n in (a,b,c,d,e,f,g+h,j,sum(other)))
        yield f"| {i} | {q['queued']:,} | {q['wait_ns']/1e6:,.1f} | {parts} |"


def gaps(rows):
    yield "| Run | Gaps ≥1 ms | Near minute | Shared ms | SET wait during gaps ms | GETs ≥47.186 ms | After gap replay | After combined replay |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i,r in enumerate(rows,1):
        if "queue" not in r:
            continue
        q = r["queue"]
        counts = " | ".join(f"{q['replay'][k]['extreme']:,}" for k in ("observed","joint","joint_queue"))
        yield (f"| {i} | {q['joint_ms']} | {q['joint_minute']} | {q['joint_ns']/1e6:.2f} | "
               f"{q['quiet_wait']/1e6:.2f} | {counts} |")


def impacts(rows):
    yield "| Run | Observed | Earlier writes | Probe | Cleanup | Queue | Joint gaps | Gaps + cleanup | Gaps + queue | ≥47.186 ms | Already waiting |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    for i,r in enumerate(rows,1):
        if "queue" not in r:
            continue
        q = r["queue"]
        v = {k:d["p99_ns"]/1e6 for k,d in q["replay"].items()}
        times = " | ".join(f"{v[k]:.3f}" for k in ("observed","publish","probe","cleanup","queue","joint"))
        yield (f"| {i} | {times} | {v['joint_max']:.3f}–{v['joint_min']:.3f} | {v['joint_queue']:.3f} | "
               f"{q['replay']['observed']['extreme']:,} | {q['blocked']:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    rows = ([collect(args.collect/case,mode,args.pilot) for case,mode,_ in cases(args.pilot)]
            if args.collect else list(map(json.loads,args.results.read_text().splitlines())))
    verify(rows,args.pilot)
    if args.collect:
        for record in rows:
            print(json.dumps(record,separators=(",",":")))
    else:
        for render in ((results,waits) if args.pilot else (results,waits,impacts,gaps)):
            print("\n".join(render(rows)))
            print()
