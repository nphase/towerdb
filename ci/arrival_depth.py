# SPDX-License-Identifier: BUSL-1.1
"""Bound per-connection backlog at GET arrival from scheduled latency ranks."""
import argparse
from bisect import bisect_right
from functools import lru_cache
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
from pcie_tail import bin_floor, validate_windows

ROOT = Path(__file__).resolve().parents[1]/"docs/results"
ORIGINAL = ROOT/"gce-pcie-failure.json"
RANKS = (100,1000,10000)
DEPTHS = (1,4,16,36)
CAUSES = ("dispatch_only","rtt_only","both","combined")
READS = [i for i in range(20) if i not in (0,7,14)]


@lru_cache(maxsize=512)
def span(k):
    """Shortest and longest distance to the kth subsequent GET, in command slots."""
    laps, offset = divmod(k,17)
    distances = [20*laps + READS[(i+offset)%17] + 20*((i+offset)//17) - first
                 for i,first in enumerate(READS)]
    return min(distances),max(distances)


@lru_cache(maxsize=512)
def neighbors(d):
    # The last k with every distance <= d and the first k with every
    # distance >= d. Only one rotation needs to be enumerated.
    start = 17*(d//20)
    options = [(k,*span(k)) for k in range(start,start+18)]
    return max(t for t in options if t[2] <= d), min(t for t in options if t[1] >= d)


def bounds(ceiling, drain, tick):
    """Bounds on the same percentile of queue length and time to earlier replies."""
    check(ceiling > 0 and tick > 0 and drain >= 0, "invalid timing")
    floor = bin_floor(ceiling)
    # Strict inequality also guarantees the successor exists at the end
    # of a finite run. At an exact tie the old reply is already verified.
    before,_ = neighbors(max(0,(floor-drain-1)//tick))
    _,after = neighbors((ceiling+tick-1)//tick)
    result = {"ahead": [before[1],after[2]-1]}
    for d in DEPTHS:
        near,far = neighbors(d)
        low = floor-far[2]*tick
        high = ceiling-near[1]*tick
        result[str(d)] = [low if low > drain else 0,max(0,high)]
    return result


def schedule(row):
    validate_windows(row)
    plan,load,g = row["plan"],row["LOAD"],row["GET"]
    rate = plan["rate"]
    check(plan["clients"] == 20 and plan.get("mixed_records") == 1 and
          plan.get("churn_ms") == 100 and "key_lanes" not in plan and
          rate in (4000,8000,16000) and load["completed"] == rate*plan["seconds"] and
          all(w["gets"] == rate*17//20 and w["sets"] == rate*3//20 and
              not w["refused"] for w in row["windows"]) and
          0 < g["p99_ns"] <= g["p999_ns"] <= g["p9999_ns"] <= g["max_ns"],
          "expected complete ordered 85/15 schedule")
    return 20*10**9//rate


def limits(row):
    tick = schedule(row)
    return [bounds(row["GET"][f"p{rank-1}_ns"],row["LOAD"]["drain_ns"],tick) for rank in RANKS]


def measure(finishes, tick):
    """Direct count at each due time. Include commands still waiting for dispatch."""
    check(finishes and len(finishes)%400 == 0 and tick > 0 and tick%20 == 0, "invalid schedule")
    vectors = {k:[] for k in ("ahead","elapsed",*map(str,DEPTHS))}
    for lane in range(20):
        ends = finishes[lane::20]
        for i,end in enumerate(ends):
            due = (20*i+lane)*(tick//20)
            check(end >= due and (not i or end >= ends[i-1]), "invalid completion order")
            if (i+lane)%20 in (0,7,14):
                continue
            vectors["elapsed"].append(end-due)
            vectors["ahead"].append(i-bisect_right(ends,due,0,i))
            for d in DEPTHS:
                vectors[str(d)].append(max(0,ends[i-d]-due) if i >= d else 0)
    for values in vectors.values():
        values.sort()
    return [{k:v[-(len(v)//rank+1)] for k,v in vectors.items()} for rank in RANKS]


def validate(row, measured):
    previous = None
    for rank,limit,x in zip(RANKS,limits(row),measured,strict=True):
        cap = row["GET"][f"p{rank-1}_ns"]
        check(set(x) == {"elapsed",*limit} and all(type(v) is int for v in x.values()) and
              bin_floor(cap) <= x["elapsed"] <= cap and
              all(lo <= x[k] <= hi for k,(lo,hi) in limit.items()) and
              (previous is None or all(previous[k] <= x[k] for k in x)), "arrival rank outside bounds")
        times = [x["elapsed"],*(x[str(d)] for d in DEPTHS)]
        check(times == sorted(times,reverse=True) and
              all((x[str(d)] > 0) == (x["ahead"] >= d) for d in DEPTHS),
              "inconsistent queue ranks")
        previous = x
    t = row["timing"]
    depth = str(row["plan"].get("pipeline_depth",1))
    credit = t["GET"]["credit"]["p99_ns"]
    check(bin_floor(credit) <= measured[0][depth] <= credit and
          (measured[0]["ahead"] == 0) == (t["free"]["n"] >= row["GET"]["samples"]*99//100),
          "pipeline counters disagree with direct count")


def validate_free(row,free):
    t = row["timing"]["free"]
    check(set(free) == set(CAUSES) and
          all(type(v) is int and 0 <= v <= row["GET_LATE"][k] for k,v in free.items()) and
          sum(free.values()) == t["late"], "free GET deadline counts")


def collect(row, folder):
    raw = (folder/row["case"]/"client").read_bytes()
    check(sha256(raw).hexdigest() == row["log"], "client recording changed")
    finishes = []
    free = dict.fromkeys(CAUSES,0)
    available = 0
    for line in raw.splitlines():
        if not line.startswith(b"CLIENT "):
            continue
        _,lane,seq,op,due,sent,end = line.split()
        due,sent,end = map(int,(due,sent,end))
        j = len(finishes)
        check((int(lane),int(seq),due) == (j%20+1,j//20,j*10**9//row["plan"]["rate"])
              and (op == b"GET") == ((j%20+j//20)%20 in READS) and op in (b"SET",b"GET")
              and due <= sent <= end, "unexpected client schedule")
        if op == b"GET" and (j < 20 or finishes[j-20] <= due):
            available += 1
            if end-due >= 250000:
                dispatch,reply = sent-due >= 250000,end-sent >= 250000
                free["both" if dispatch and reply else "dispatch_only" if dispatch
                     else "rtt_only" if reply else "combined"] += 1
        finishes.append(end)
    check(available == row["timing"]["free"]["n"], "wrong free GET count")
    validate_free(row,free)
    check(len(finishes) == row["LOAD"]["completed"] and
          max(0,max(finishes)-row["plan"]["seconds"]*10**9) == row["LOAD"]["drain_ns"],
          "incomplete recording")
    measured = measure(finishes,schedule(row))
    validate(row,measured)
    return dict(case=row["case"],log=row["log"],measured=measured,free_late=free)


def report(row):
    from compact_report import table
    def show(pair):
        return "–".join(f"{v/1e6:.6f}" for v in pair)
    rows = []
    for rank,limit in zip(RANKS,limits(row),strict=True):
        rows.append((f"p{100-100/rank:g}",row["GET"]["samples"]//rank+1,
                     "–".join(map(str,limit["ahead"])),*(show(limit[str(d)]) for d in DEPTHS)))
    table(["Rank","Minimum GET count","Earlier commands",*(f"{d} back, ms" for d in DEPTHS)],rows)


def comparison(trials,records):
    from compact_report import table
    groups = {}
    causes = {}
    for row,record in zip(trials,records,strict=True):
        check((row["case"],row["log"]) == (record["case"],record["log"]), "wrong client recording")
        validate(row,record["measured"])
        validate_free(row,record["free_late"])
        client = "macOS" if row["client_system"] == "Darwin" else "Linux"
        key = client,row["plan"]["rate"],row["plan"].get("pipeline_depth",0)
        groups.setdefault(key,[]).append(record["measured"])
        counts = causes.setdefault(key,dict.fromkeys(CAUSES,0))
        for k in CAUSES:
            counts[k] += record["free_late"][k]
    def interval(group,i):
        counts = [r[i]["ahead"] for r in group]
        return f"{min(counts):,}–{max(counts):,}" if min(counts) != max(counts) else counts[0]
    table(["Client","Rate","Window","Runs","p99","p99.9","p99.99"],
          [(client,rate,depth or "Serial",len(group),*(interval(group,i) for i in range(3)))
           for (client,rate,depth),group in sorted(groups.items())])
    table(["Client","Rate","Window","Late when free","Dispatch only","RTT only","Both","Combined"],
          [(client,rate,depth or "Serial",sum(counts.values()),*(counts[k] for k in CAUSES))
           for (client,rate,depth),counts in sorted(causes.items())])


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("result",type=Path,nargs="?",default=ORIGINAL)
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--collect",type=Path,nargs=3,metavar=("LINUX","MACOS","LOWER"))
    mode.add_argument("--pipeline",action="store_true",help="verify the pipeline replays and print their table")
    cli.add_argument("--results",type=Path,default=ROOT/"pipeline")
    args = cli.parse_args()
    if args.collect or args.pipeline:
        from pipeline_report import read, verify_all
        linux,host,restarts,lower = [read(args.results/name) for name in
                                    ("linux.jsonl","macos.jsonl","restarts.jsonl","lower.jsonl")]
        verify_all(linux,host,restarts,lower)
        if args.pipeline:
            comparison(linux+host+lower,read(args.results/"arrival.jsonl"))
        else:
            for rows,folder in zip((linux,host,lower),args.collect,strict=True):
                for row in rows:
                    print(json.dumps(collect(row,folder),sort_keys=True),flush=True)
    else:
        report(json.loads(args.result.read_text()))
