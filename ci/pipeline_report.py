# SPDX-License-Identifier: BUSL-1.1
"""Reconcile scheduled GET time with client credits and ordered socket replies."""
import argparse
from bisect import bisect_right
from collections import deque
import json
from pathlib import Path

from compact_report import table
from cycle_ledger import _simulate, requests
from dispatch_report import percentile
from durable_report import check
from guest_period import BASE, MINUTE
from pipeline_trial import cases, desktop_cases, DEPTHS, HOST_DEPTHS, RATES
from queue_clock import collect as collect_run
from read_timing import summary, verify_summary
from step_report import COUNT, KEYS, ORIGINAL, RATE, SECONDS, TARGET, verify_workload

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/pipeline"
STAGES = ("credit","dispatch","earlier","remaining")
LIMITS = {"late":TARGET, "extreme":ORIGINAL}


def split(due, release, sent, prior, finish):
    """The previous reply can overlap the RTT even when dispatch was on time."""
    check(0 <= release <= prior <= finish and max(due,release) <= sent <= finish, "reply order")
    return (max(due,release)-due, sent-max(due,release), max(sent,prior)-sent, finish-max(sent,prior))


def trace(folder,depth,row,rate):
    count = rate*SECONDS
    queues = [deque() for _ in range(20)]
    commands = requests(KEYS,count)
    end_times = []
    free_gets = []
    kinds = []
    series = {op:{k:[] for k in ("elapsed","send","rtt",*STAGES)} for op in ("GET","SET")}
    counts = {limit:dict.fromkeys(STAGES,0) for limit in LIMITS}
    waits,late = [0]*SECONDS,[0]*SECONDS
    after = dict(GET=0,SET=0)
    peak = overlapped = completed = late_wait = blocked = 0
    last_sent = [0]*20
    for line in (folder/"client").read_bytes().splitlines():
        if not line.startswith(b"CLIENT "):
            continue
        j = len(end_times)
        check(j < count, "unexpected command")
        _,socket,seq,kind,due,sent,finish = line.split()
        lane = j%20
        due,sent,finish = map(int,(due,sent,finish))
        op = kind.decode()
        _,put = next(commands)
        check((int(socket),int(seq),op,due) == (lane+1,j//20,"SET" if put else "GET",j*10**9//rate)
              and sent >= last_sent[lane], "changed arrival or send order")
        last_sent[lane] = sent
        q = queues[lane]
        while q and q[0] <= sent:
            q.popleft()
        overlapped += bool(q)
        q.append(finish)
        peak = max(peak,len(q))
        check(len(q) <= depth, "credit overrun")
        prior = end_times[j-20] if j >= 20 else 0
        index = j-20*depth
        release = end_times[index] if index >= 0 else 0
        parts = split(due,release,sent,prior,finish)
        d = series[op]
        for k,duration in zip(d,(finish-due,sent-due,finish-sent,*parts),strict=True):
            d[k].append(duration)
        end_times.append(finish)
        kinds.append(op)
        completed += finish <= SECONDS*10**9
        if put:
            continue
        if prior <= due:
            free_gets.append(finish-due)
        if parts[0]:
            after[kinds[index]] += 1
            waits[j//rate] += parts[0]
        if finish-due >= TARGET:
            late[j//rate] += 1
            blocked += parts[0] > 0
            late_wait += parts[0]
        for label,limit in LIMITS.items():
            if finish-due >= limit:
                deadline = due+limit
                k = "credit" if release >= deadline else "dispatch" if sent >= deadline else (
                    "earlier" if prior >= deadline else "remaining")
                counts[label][k] += 1
    check(len(end_times) == count and completed == row["LOAD"]["in_window"] and
          max(0,max(end_times)-SECONDS*10**9) == row["LOAD"]["drain_ns"], "wrong drain")
    check(after == dict(GET=row["DISPATCH"]["after_get"],SET=row["DISPATCH"]["after_set"]) and
          blocked == row["GET_LATE"]["blocked"] and late_wait == row["GET_LATE"]["blocked_ns"] and
          waits == [w["blocked_ns"] for w in row["windows"]] and
          late == [w["late"] for w in row["windows"]], "different waits")
    by_time = sorted(end_times)
    for i,w in enumerate(row["windows"],1):
        check(w["backlog"] == i*rate-bisect_right(by_time,i*10**9), "wrong backlog")
    check(percentile(sorted(series["GET"]["elapsed"]),5000) == row["GET"]["p50_ns"], "GET median")
    return dict(peak=peak,overlapped=overlapped,deadline=counts,free=summary(free_gets),
                **{op:{k:summary(v) for k,v in d.items()} for op,d in series.items()})


def collect(folder,depth,host=False,rate=RATE):
    row = collect_run(folder,"plain",host)
    row["timing"] = trace(folder,depth or 1,row,rate)
    return row


def verify_timing(r,depth,rate=RATE):
    count = rate*SECONDS
    t = r["timing"]
    budget = depth or 1
    check(("PIPELINE" in r) == bool(depth) and
          1 <= t["peak"] <= budget and 0 <= t["overlapped"] <= count-20 and
          (t["peak"] > 1) == bool(t["overlapped"]), "wrong outstanding count")
    if depth:
        p = r["PIPELINE"]
        check(p["peak"] == t["peak"] and p["overlapped"] == t["overlapped"] and
              0 <= p["refreshed"] <= r["CHURN"]["updated_reads"] and
              (depth > 1 or not p["refreshed"]), "pipeline counters disagree")
    for op,n in (("GET",count*17//20),("SET",count*3//20)):
        d = t[op]
        check(set(d) == {"elapsed","send","rtt",*STAGES}, "missing phase")
        for v in d.values():
            verify_summary(v)
            check(v["n"] == n, "wrong sample count")
        for key,hist,total in (("elapsed","p99_ns","elapsed_ns"), ("send","dispatch_p99_ns","dispatch_ns"),
                               ("rtt","rtt_p99_ns","rtt_ns")):
            check(d[key]["p99_ns"] == r[op][hist] and d[key]["total_ns"] == r[op+"_SUM"][total],
                  "timing summary disagrees with client")
        def cost(*keys):
            return sum(d[k]["total_ns"] for k in keys)
        check(cost("credit","dispatch") == cost("send") and cost("earlier","remaining") == cost("rtt")
              and cost("send","rtt") == cost("elapsed") and
              (budget > 1 or cost("earlier") == 0), "unbalanced reply intervals")
    g = t["GET"]
    free = t["free"]
    verify_summary(free)
    check(all(free[k] <= g["elapsed"][k] for k in ("n","late","extreme","max_ns","total_ns"))
          and free["n"]-free["late"] <= g["elapsed"]["n"]-g["elapsed"]["late"] and
          free["n"]+r["DISPATCH"]["after_get"]+r["DISPATCH"]["after_set"] <= g["elapsed"]["n"],
          "invalid free connection sample")
    check(set(t["deadline"]) == set(LIMITS), "missing deadline")
    for level,x in t["deadline"].items():
        check(set(x) == set(STAGES) and all(type(n) is int and n >= 0 for n in x.values()) and
              sum(x.values()) == g["elapsed"][level] and x["credit"] == g["credit"][level] and
              x["credit"]+x["dispatch"] == g["send"][level] and
              (budget > 1 or not x["earlier"]), "wrong deadline crossing")
    wait,late = r["DISPATCH"],r["GET_LATE"]
    check(g["credit"]["total_ns"] == wait["blocked_ns"] == sum(w["blocked_ns"] for w in r["windows"])
          and g["dispatch"]["total_ns"] == wait["other_ns"] == sum(w["other_ns"] for w in r["windows"])
          and g["elapsed"]["late"] == sum(w["late"] for w in r["windows"])
          == sum(late[k] for k in ("dispatch_only","rtt_only","both","combined"))
          and g["rtt"]["late"] == late["rtt_only"]+late["both"]
          and g["send"]["late"] == late["dispatch_only"]+late["both"]
          and min(*wait.values(),*late.values()) >= 0 and
          late["blocked_ns"] <= min(wait["blocked_ns"],late["dispatch_ns"]) and
          late["blocked"] <= min(g["elapsed"]["late"],wait["after_get"]+wait["after_set"]) and
          late["dispatch_ns"] <= g["send"]["total_ns"] and late["rtt_ns"] <= g["rtt"]["total_ns"]
          and r["windows"][-1]["backlog"] == count-r["LOAD"]["in_window"], "wrong deadline totals")


def order(host,lower):
    if lower:
        return RATES,desktop_cases(True)
    depths = HOST_DEPTHS if host else DEPTHS
    return [(RATE,d) for d in depths], desktop_cases(False) if host else cases()


def verify(rows,host=False,lower=False):
    settings,schedule = order(host,lower)
    check(len(rows) == len(settings), "incomplete trial")
    for i,(r,(rate,depth),(case,_,_)) in enumerate(zip(rows,settings,schedule,strict=True)):
        verify_workload(r,case,"macos" if host else "linux",pipeline_depth=depth,rate=rate)
        check(r["start_ns"] == r["schedule_ns"] > 0, "different client origins")
        info = r["info"]
        check(info["poll_us"] == 250 and info["read_depth"] == 8 and
              info["adaptive_wake"] == info["rotate_accept"] == 1 and
              not any(info[k] for k in ("poll_gets_before_service","share_gets","wide_reclaim")) and
              all(info[f"reactor_{j}_ring_async_commits"] > 0 for j in range(4)) and
              all(r[k] == rows[0][k] and len(bytes.fromhex(r[k])) == 32
                  for k in ("binary","client_binary")) and not r["expiry_watch"],
              "server settings or binaries changed")
        verify_timing(r,depth,rate)
        if host:
            check(not any(k in r for k in ("clock","server_cpu","center")), "mixed clock domains")
            continue
        first = rows[0]["center"]
        check((first-BASE)%MINUTE == 0 and r["center"] == first+i*MINUTE//2 and
              4*10**9 <= r["center"]-r["start_ns"] <= 8*10**9 and
              r["target_binary"] == rows[0]["target_binary"] and len(bytes.fromhex(r["target_binary"])) == 32,
              "different timing position or target")
        cpu,spare = r["server_cpu"],r["clock"]
        check(0 < cpu["ticks"]*10**9 <= 5*cpu["wall_ns"]*cpu["hz"] and cpu["wall_ns"] >= SECONDS*10**9 and
              len(bytes.fromhex(spare["hash"])) == 32 and 0 <= spare["n"]*10**6 <= spare["ns"]
              <= min(spare["n"]*spare["max_ns"],SECONDS*10**9) and 0 <= spare["max_ns"] <= spare["ns"],
              "CPU accounting")


def verify_restarts(records):
    # Build the expected ledger without trusting any recorded version.
    _,_,digest,_,_,expiring,_ = _simulate(120,16000,2,True,{},requests)
    check(len(records) == 4, "missing cross-runtime restart")
    for i,r in enumerate(records):
        depth = (1,16)[i%2]
        check(r["depth"] == depth and r["seastar"] is (i >= 2) and r["reopened_seastar"] is (i < 2)
              and r["wraps"] >= 2 and r["cleanups"] > 0 and r["checked"] == 120 and not r["refused"]
              and r["ledger"] == digest and len(bytes.fromhex(r["log"])) == 32 and
              r["gets"] == 27200 and r["sets"] == 4800 and 0 <= r["expired"] <= expiring,
              "wrong ledger or restart")
        check(1 <= r["peak"] <= depth and 0 <= r["refreshed"] <= r["gets"] and
              0 <= r["overlapped"] <= 31980 and (r["overlapped"] > 0) == (r["peak"] > 1) == (depth > 1)
              and (depth > 1 or not r["refreshed"]), "invalid runtime pipeline")


def verify_all(linux,host,restarts,lower):
    verify(linux)
    verify(host,True)
    verify(lower,True,True)
    check(all(host[0][k] == lower[0][k] for k in ("binary","client_binary")) and
          all(len({r["digest"] for r in lower if r["plan"]["rate"] == rate}) == 1 for rate in (4000,8000)),
          "different builds or ledgers at reduced loads")
    verify_restarts(restarts)
    check(linux[0]["binary"] == host[0]["binary"] and linux[0]["client_binary"] != host[0]["client_binary"],
          "server must match across client platforms")
    check(len({r["digest"] for r in linux+host}) == 1, "inconsistent recovered ledger")


def matched(rows,depth):
    # Two appearances per phase for each setting in Linux and two
    # appearances per setting in macOS. Within a phase use run order.
    def selected(setting):
        positions = [i for i,r in enumerate(rows) if r["plan"].get("pipeline_depth",0) == setting]
        return sorted(positions,key=lambda i:i%2) if len(rows) == len(DEPTHS) else positions
    return list(zip(selected(depth),selected(0),strict=True))


def report(linux,host,restarts,lower):
    def ms(ns):
        return f"{ns/1e6:.3f}"

    def label(depth):
        return depth or "Serial"

    def details(rows,desktop):
        table(["Run","Window",("By 12 s" if desktop else "Spare gaps ms"),"Peak","Overlapped","GET p99 ms",
               "Send p99 ms","RTT p99 ms","SET p99 ms","Late GETs","Backlog","Drain ms","Checked"],
              [(i,label(r["plan"].get("pipeline_depth")),ms(r["clock"]["ns"]) if not desktop else r["LOAD"]["in_window"],
                r["timing"]["peak"],r["timing"]["overlapped"],ms(r["GET"]["p99_ns"]),
                ms(r["GET"]["dispatch_p99_ns"]),ms(r["GET"]["rtt_p99_ns"]),ms(r["SET"]["p99_ns"]),
                r["timing"]["GET"]["elapsed"]["late"],COUNT-r["LOAD"]["in_window"],
                ms(r["LOAD"]["drain_ns"]),r["checked"]) for i,r in enumerate(rows,1)])

    details(linux,False)
    details(host,True)
    results,thresholds = [],[]
    for name,rows,depth in ((name,rows,d) for name,rows in (("Linux",linux),("macOS",host))
                            for d in (0,1,4,16)):
        pairs = matched(rows,depth)
        def wins(op):
            return sum(rows[a][op]["p99_ns"] < rows[b][op]["p99_ns"] for a,b in pairs) if depth else "—"
        timings = [rows[i]["timing"] for i,_ in pairs]
        total = sum(t["GET"]["elapsed"]["total_ns"] for t in timings)
        shares = [sum(t["GET"][k]["total_ns"] for t in timings)/total for k in STAGES]
        results.append((name,label(depth),len(pairs),wins("GET"),wins("SET"),
                        sum(t["overlapped"] for t in timings),
                        *(f"{100*x:.2f}%" for x in shares),
                        sum(t["GET"]["elapsed"]["late"] for t in timings)))
        for level,threshold in (("late","250 µs"),("extreme","47.186 ms")):
            counts = [sum(t["deadline"][level][k] for t in timings) for k in STAGES]
            thresholds.append((name,label(depth),threshold,*counts,sum(counts)))
    table(["Client","Window","Runs","GET wins","SET wins","Overlapped","Full window","Other dispatch",
           "Previous reply","Remaining","Late GETs"],results)
    table(["Client","Window","Threshold","Full window","Other dispatch","Previous reply",
           "Remaining","Total"],thresholds)
    def runtime(seastar):
        return "Seastar" if seastar else "Native"
    table(["Writer","Depth","Peak","Overlapped","Refreshed","Expired GETs","Wraps","Cleanups",
           "Reopened","Checked"],
          [(runtime(r["seastar"]),r["depth"],r["peak"],r["overlapped"],r["refreshed"],r["expired"],
            r["wraps"],r["cleanups"],runtime(r["reopened_seastar"]),r["checked"]) for r in restarts])
    table(["Run","Rate","Window","GET p50 ms","GET p99 ms","RTT p99 ms","SET p99 ms","Late GETs",
           "Overlapped","Peak backlog","End backlog","Drain ms","Checked"],
          [(i,rate,label(d),ms(r["GET"]["p50_ns"]),ms(r["GET"]["p99_ns"]),ms(r["GET"]["rtt_p99_ns"]),
            ms(r["SET"]["p99_ns"]),r["timing"]["GET"]["elapsed"]["late"],r["timing"]["overlapped"],
            max(w["backlog"] for w in r["windows"]),rate*SECONDS-r["LOAD"]["in_window"],
            ms(r["LOAD"]["drain_ns"]),r["checked"]) for i,(r,(rate,d)) in enumerate(zip(lower,RATES,strict=True),1)])
    groups = {}
    for name,rows in (("Linux",linux),("macOS",host+lower)):
        for r in rows:
            k = name,r["plan"]["rate"],r["plan"].get("pipeline_depth",0)
            group = groups.setdefault(k,[0,0,0])
            group[0] += r["GET"]["samples"]
            group[1] += r["timing"]["free"]["n"]
            group[2] += r["timing"]["free"]["late"]
    table(["Client","Rate","Window","GETs","Free at arrival","Late when free","Late % when free"],
          [(name,rate,label(d),gets,n,late,f"{100*late/n:.2f}%" if n else "—")
           for (name,rate,d),(gets,n,late) in sorted(groups.items())])


def read(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    inputs = cli.add_mutually_exclusive_group()
    inputs.add_argument("--collect",type=Path)
    inputs.add_argument("--collect-desktop",type=Path)
    inputs.add_argument("--collect-lower",type=Path)
    inputs.add_argument("--results",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    folder = args.collect or args.collect_desktop or args.collect_lower
    if folder:
        host = not args.collect
        settings,schedule = order(host,bool(args.collect_lower))
        for (rate,depth),(case,_,_) in zip(settings,schedule,strict=True):
            r = collect(folder/case,depth,host,rate)
            verify_timing(r,depth,rate)
            print(json.dumps(r,sort_keys=True),flush=True)
    else:
        suite = [read(args.results/k) for k in ("linux.jsonl","macos.jsonl","restarts.jsonl","lower.jsonl")]
        verify_all(*suite)
        report(*suite)
