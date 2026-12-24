# SPDX-License-Identifier: BUSL-1.1
"""Compare one extra completion check with the default loop under the same offered load."""
import argparse
import json
from pathlib import Path

from compact_report import table
from durable_report import check
import earlier_replies
from get_poll_trial import cases, FLAG
from read_timing import summary, verify_summary
import rx_report
from step_report import COUNT, N

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/get-poll"
COUNTERS = ("extra_get_polls", "useful_get_polls", "extra_get_completions")
STAGES = ("admission", "owner", "reply", "queue", "io")


def record(folder, origin, samples, commands, *args):
    v = rx_report.record(folder, origin, samples, commands, *args)
    # Each operation has three serial RTT intervals. Queue and I/O cover
    # disjoint subsets of owner time. Count inline GETs with zero I/O.
    detail = {op:{k:[] for k in STAGES} for op in ("GET", "SET")}
    submitted = [0]*4
    for x, (put,sent,end,_,_) in zip(samples, commands, strict=True):
        if not put and x[7]:
            submitted[x[4]] += 1
        admission, ready = x[5], x[11]
        queue = x[6]-(x[16] or admission)
        io = (ready if put else x[8])-x[7]
        times = (admission-origin-sent, ready-admission, origin+end-ready, queue, io)
        check(min(times) >= 0 and queue+io <= times[1], "wrong GET or SET timing")
        for key,t in zip(STAGES,times,strict=True):
            detail["SET" if put else "GET"][key].append(t)
    v["service"] = {op:{k:summary(a) for k,a in d.items()} for op,d in detail.items()}
    v["submitted"] = submitted
    v["earlier"] = earlier_replies.remaining(commands)
    return v


def counters(info, enabled, prefix=""):
    n = info[prefix+"async_gets"]
    check(type(n) is int and n > 0, "no asynchronous requests")
    if not enabled:
        check(not any(prefix+k in info for k in COUNTERS), "unexpected extra poll counters")
        return (n,0,0,0)
    polls,useful,done = (info[prefix+k] for k in COUNTERS)
    check(all(type(v) is int for v in (polls,useful,done)) and
          0 < useful <= polls and useful <= done <= min(n,info["read_depth"]*useful),
          "inconsistent GET completion counts")
    return n,polls,useful,done


def totals(row):
    info = row["info"]
    return tuple(map(sum,zip(*(counters(info,info["poll_gets_before_service"],f"reactor_{i}_")
                              for i in range(4)),strict=True)))


def verify(rows):
    rx_report.verify(rows,cases)
    for r,(_,mode,flags) in zip(rows,cases(),strict=True):
        m = r["info"]
        check(m["poll_gets_before_service"] == (FLAG in flags) and m["share_gets"] == 0 and
              totals(r)[0] <= N, "wrong GET polling mode")
        if mode != "rx":
            continue
        check(r["rx"]["submitted"] == [m[f"reactor_{i}_async_gets"] for i in range(4)],
              "GET submissions disagree with owner traces")
        earlier_replies.verify(r["rx"]["earlier"],r["rx"]["replay"]["observed"])
        z = r["GET_LATE"]
        check(r["rx"]["earlier"]["late"]["all"] >= z["both"]+z["rtt_only"],
              "service must include the round trip")
        for op,count in (("GET",N),("SET",COUNT-N)):
            d = r["rx"]["service"][op]
            check(set(d) == set(STAGES), "missing timing stage")
            for v in d.values():
                verify_summary(v)
                check(v["n"] == count, "missing timing sample")
            check(sum(d[k]["total_ns"] for k in STAGES[:3]) == r[op+"_SUM"]["rtt_ns"] and
                  sum(d[k]["total_ns"] for k in STAGES[3:]) <= d["owner"]["total_ns"] and
                  all(d[k]["p99_ns"] <= d["owner"]["p99_ns"] for k in STAGES[3:]),
                  "inconsistent service timing")


def verify_runtime(records):
    check(len(records) == 4, "missing restart")
    for i,r in enumerate(records):
        writer = i >= 2
        check(r["seastar"] is writer and r["poll_gets_before_service"] == i%2 and
              r["reopened_seastar"] is (not writer) and r["read_depth"] == 8 and
              r["checked"] == 120 and r["sets"] == 1200 and r["gets"] == 6800 and
              r["wraps"] >= 2 and r["cleanups"] > 0 and not r["refused"], "wrong runtime trial")
        check(counters(r,i%2)[0] == r["gets"], "wrong asynchronous GET count")


def pairs(rows):
    # Match phase and instrumentation. Order each pair as control, extra.
    for base in range(0,len(rows),4):
        for j in (base,base+1):
            yield (j+2,j) if rows[j]["info"]["poll_gets_before_service"] else (j,j+2)


def report(rows, runtime):
    def ms(n):
        return f"{n/1e6:.3f}"

    def arm(info):
        return "Extra" if info["poll_gets_before_service"] else "Default"

    def cpu(r):
        c = r["server_cpu"]
        return c["ticks"]*1e9/c["hz"]/c["wall_ns"]

    def late(r):
        return sum(w["late"] for w in r["windows"])

    def us(n):
        return f"{n/1e3:.1f}"

    table(["Run","Build","Phase","Loop","Spare gaps ms","GET p99 ms","RTT p99 ms","SET p99 ms",
           "Late GETs","Backlog","CPU cores","Recovered"],
          [(i,"RX" if "rx" in r else "Plain","Center" if i%2 else "Offset",arm(r["info"]),ms(r["clock"]["ns"]),
            ms(r["GET"]["p99_ns"]),ms(r["GET"]["rtt_p99_ns"]),ms(r["SET"]["p99_ns"]),
            late(r),COUNT-r["LOAD"]["in_window"],f"{cpu(r):.2f}",r["checked"])
           for i,r in enumerate(rows,1)])
    table(["Default","Extra","Δ spare ms","Δ GET p99 ms","Δ GET RTT p99 µs","Δ SET p99 ms",
           "Δ late GETs","Δ CPU cores"],
          [(a+1,b+1,ms(e["clock"]["ns"]-c["clock"]["ns"]),ms(e["GET"]["p99_ns"]-c["GET"]["p99_ns"]),
            us(e["GET"]["rtt_p99_ns"]-c["GET"]["rtt_p99_ns"]),ms(e["SET"]["p99_ns"]-c["SET"]["p99_ns"]),
            late(e)-late(c),f"{cpu(e)-cpu(c):.2f}") for a,b in pairs(rows) for c,e in [(rows[a],rows[b])]])
    table(["Run","Async GETs","Extra checks","Useful","Useful %","Completed","Share %"],
          [(i,n,p,u,f"{100*u/p:.2f}",d,f"{100*d/n:.2f}") for i,r in enumerate(rows,1)
           for n,p,u,d in [totals(r)] if p])
    table(["Run","Operation","Admission µs","Owner µs","Reply µs","Queue µs","I/O µs","I/O ≥250 µs"],
          [(i,op,*(us(d[k]["p99_ns"]) for k in STAGES),d["io"]["late"]) for i,r in enumerate(rows,1)
           if "rx" in r for op in ("GET","SET") for d in [r["rx"]["service"][op]]])
    def pct(n,d):
        return f"{100*n/d:.2f}%" if d else "—"

    table(["Run","GETs ≥47.186 ms","Prior ≥47.186 ms","Waiting behind prior replies",
           "GET read share","SET queue share","Spare overlap"],
          [(i,t["n"],r["rx"]["first"]["extreme"]["prior"],pct(b,t["elapsed"]),
            pct(t["GET"]["data"],b),pct(t["SET"]["queue"],b),pct(t["spare"],b))
           for i,r in enumerate(rows,1) if "rx" in r for t in [r["rx"]["blocking"]]
           for b in [t["blocked"]]])

    def engine(b):
        return "Seastar" if b else "Native"
    table(["Writer","Loop","Checks","Useful","Completed","Wraps","Cleanups","Reopened","Verified"],
          [(engine(r["seastar"]),arm(r),*(r.get(k,"—") for k in COUNTERS),r["wraps"],
            r["cleanups"],engine(r["reopened_seastar"]),r["checked"]) for r in runtime])
    table(["Run","Observed ms","Zero GET read ms","Zero SET queue ms","Zero both ms",
           "Zero owner ms","Zero admission and owner ms"],
          [(i,*(ms(v[k]["p99_ns"]) for k in ("observed","read","set_queue","read_and_set_queue",
                                             "owner","server"))) for i,r in enumerate(rows,1)
           if "rx" in r for v in [r["rx"]["replay"]]])
    labels = earlier_replies.LABELS
    traces = [(i,r["rx"]["earlier"]) for i,r in enumerate(rows,1) if "rx" in r]
    detail = [(i,"47.186 ms",*(x["extreme"][k] for k in labels)) for i,x in traces]
    for level,name in (("extreme","47.186 ms"),("late","250 µs")):
        detail.append(("Total",name,*(sum(x[level][k] for _,x in traces) for k in labels)))
    table(["Run","Threshold","Observed","1 prior","2 prior","4 prior","8 prior","16 prior","All prior"],detail)


def read(path):
    return [json.loads(s) for s in path.read_text().splitlines()]


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    options = cli.add_mutually_exclusive_group()
    options.add_argument("--collect", type=Path)
    options.add_argument("--results", type=Path, default=ARCHIVE)
    args = cli.parse_args()
    if args.collect:
        for case,mode,_ in cases():
            r = rx_report.collect(args.collect/case,mode,record)
            print(json.dumps(r,sort_keys=True),flush=True)
    else:
        rows, runtime = (read(args.results/name) for name in ("runs.jsonl","runtime.jsonl"))
        verify(rows)
        verify_runtime(runtime)
        report(rows,runtime)
