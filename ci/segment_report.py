# SPDX-License-Identifier: BUSL-1.1
"""Check a fixed network with two different TCP segment sizes."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

import isolated_report as base
from cycle_ledger import SIZES
from durable_report import check
from isolated_hosts import MSS, SEGMENTS
from pipe_timing import TARGET
import reply_progress

ORDER = [case for case,_ in SEGMENTS]
ARCHIVE = base.ARCHIVE.with_name("segments.jsonl")
PRIOR = base.ARCHIVE.with_name("reply-progress.jsonl")
NAMES = ("get","set")
COUNTERS = ("n","attempts","gap","matched","partial","missing","invalid",
            "before","after","last","early","final","without_gap")


def sockets(samples,position,n):
    mss = MSS[position-1]
    check(len(samples) == 20 and n%20 == 0,"wrong socket count")
    for i,s in enumerate(samples,1):
        lane,size,first,last,advertised,final,rcv,received,sent,payload,retrans = s
        check(all(type(v) is int and v >= 0 for v in s) and
              lane == i and size == mss and first == last == advertised == final and
              first in (mss,mss-12) and rcv > 0 and
              min(received,sent) >= n//20 and payload >= n//20,
              "effective segment size or TCP counters changed")


def classify(trace,start,end):
    calls,gap,failed,last,begin,before,wall,after,kernel,queued,consumed = trace
    check(all(type(v) is int and v >= 0 for v in trace) and
          calls >= 1 and end-start >= TARGET and 0 < gap <= end-start and
          start <= begin <= before <= after <= end and start <= last <= end and
          (last <= begin or after <= last) and
          ((calls == 1 and not failed) or (calls > 1 and start <= failed <= last)) and
          (calls == 1 or last-failed <= gap),"bad read gap")
    check(wall > 0 and consumed > 0 and (not kernel or queued > 0) and
          end-last <= gap,"bad reply timestamp")
    if not kernel:
        return "missing",0,0
    if queued != consumed:
        return "partial",0,0
    # Only use Linux software timestamps comparable to the enclosing
    # client exchange. A wall clock step can invalidate the conversion.
    lo,hi = before+kernel-wall,after+kernel-wall
    if not (start <= lo <= hi <= end and kernel <= wall):
        return "invalid",0,0
    return "matched",lo,hi


def observe(row,client,post):
    """Replay every RTT >= 250 us, keeping the loading phase separate."""
    lines = client.splitlines()
    tcp = [list(map(int,s.split()[1:])) for s in lines if s.startswith(b"SEGMENT ")]
    sockets(tcp,row["pipeline_trial"],row["LOAD"]["completed"])
    traced = "joined" in row
    probes = (s for s in lines if s.startswith(b"RECEIVE "))
    samples = (s for s in lines if s.startswith(b"CLIENT "))
    widths = base.widths(row["plan"]["keys"],row["LOAD"]["completed"])
    classes = [[] for _ in SIZES]
    result = dict(tcp=tcp)
    by_slot = {}
    for x in post.get("samples",[])+([post["origin"]] if "origin" in post else []):
        by_slot.setdefault(x["slot"],[]).append(x)
    groups = {name:dict.fromkeys(COUNTERS,0) for name in NAMES}
    for j,(size,line) in enumerate(zip(widths,samples,strict=True)):
        _,_,_,op,a,b,c = line.split()
        due,start,end = int(a),int(b),int(c)
        put = size == 255
        check(op == (b"SET" if put else b"GET"),"changed operation")
        if not put:
            classes[size].append(end-due)
        if end-start < TARGET or not traced:
            continue
        raw = next(probes,None)
        check(raw,"missing slow RTT")
        slot,*trace = map(int,raw.split()[1:])
        check(slot == j,"unexpected RTT sample")
        kind,lo,hi = classify(trace,start,end)
        g = groups[NAMES[put]]
        g["n"] += 1
        g["attempts"] += trace[0]
        g["gap"] += trace[1] >= TARGET
        g["without_gap"] += end-start-trace[1] >= TARGET
        g["last"] += trace[2]-start >= TARGET
        g["final"] += end-trace[3] >= TARGET
        g[kind] += 1
        if kind == "matched":
            g["before"] += lo-start >= TARGET
            g["after"] += end-hi >= TARGET
            g["early"] += hi <= trace[2]
        for x in by_slot.get(j,[]):
            x["receive"] = trace
    check(next(probes,None) is None,"surplus receive record")
    result["classes"] = [[len(v),sum(t >= TARGET for t in v),sorted(v)[len(v)-1-len(v)//100]]
                         for v in classes]
    if traced:
        result.update(groups=groups,progress=post)
    return result


def verify_row(row):
    i = row["pipeline_trial"]
    check(1 <= i <= 8 and "arrivals" in row,"missing TCP trial")
    x = row["segments"]
    sockets(x["tcp"],i,row["LOAD"]["completed"])
    check(len(x["classes"]) == 3 and sum(v[1] for v in x["classes"]) == base.probes.misses(row),
          "wrong GET distribution")
    for (n,late,p99),(_,size) in zip(x["classes"],SIZES,strict=True):
        h = row[f"GET_{size}"]
        check(n == h["samples"] and 0 <= late <= n and
              (p99 >= TARGET) == (late > n//100) and
              base.arrivals.bin_floor(h["p99_ns"]) <= p99 <= h["p99_ns"],"wrong GET size tail")
    check(("groups" in x) == ("progress" in x) == ("joined" in row),"wrong instrumentation")
    if "groups" not in x:
        return
    reply_progress.verify(x["progress"],row)
    origin = x["progress"].get("origin")
    reply_progress.verify_origin(origin,row)
    if origin:
        start,end = reply_progress.longest(row["arrivals"])["first"][-2:]
        check(("receive" in origin) == (end-start >= TARGET),"wrong origin read coverage")
        if "receive" in origin:
            classify(origin["receive"],start,end)
    check(set(x["groups"]) == set(NAMES),"missing operation class")
    for name,g in x["groups"].items():
        n = g["n"]
        check(set(g) == set(COUNTERS) and
              all(type(v) is int and 0 <= v <= n for k,v in g.items() if k != "attempts") and
              n <= row[name.upper()]["samples"] and type(g["attempts"]) is int and
              g["attempts"] >= n and (n or not g["attempts"]) and
              sum(g[k] for k in ("matched","partial","missing","invalid")) == n and
              max(g["before"],g["after"],g["early"]) <= g["matched"],"receive totals")
    late = row["GET_LATE"]
    check(x["groups"]["get"]["n"] == late["both"]+late["rtt_only"],"GET RTT total")
    for incident in x["progress"]["samples"]:
        trace = incident.get("receive")
        check(trace and len(trace) == 11,"missing delayed reply sample")
        kind,_,_ = classify(trace,incident["start"],incident["finish"])
        j = incident["slot"]
        g = x["groups"][NAMES[(j%20+j//20)%20 in (0,7,14)]]
        check(g[kind] and trace[0] <= g["attempts"] and (trace[1] < TARGET or g["gap"]),
              "delayed reply inconsistent with totals")


def collect(folder):
    post = {}
    row = base.collect(folder,arms=SEGMENTS,
                       observer=lambda *args:post.update(reply_progress.progress(*args)))
    row["segments"] = observe(row,(folder/"client").read_bytes(),post)
    verify_row(row)
    return row


def verify(rows):
    base.verify(rows,arms=SEGMENTS)
    for row in rows:
        verify_row(row)


def previous():
    archived = list(map(json.loads,PRIOR.read_bytes().splitlines()))
    rows = [x for x in map(json.loads,base.ARCHIVE.read_bytes().splitlines()) if "joined" in x]
    check(len(rows) == len(archived) == 4,"missing original trace")
    for x,r in zip(archived,rows,strict=True):
        check((x["trial"],x["log"],x["trace"]) == (r["pipeline_trial"],r["log"],r["joined"]["trace"]),
              "different source logs")
        reply_progress.verify(x["result"],r)
        r["segments"] = dict(progress=x["result"])
    return rows


def rebuild_previous(root):
    for r in map(json.loads,base.ARCHIVE.read_bytes().splitlines()):
        if "joined" not in r:
            continue
        folder = root/r["case"]
        def recording(name,digest):
            data = (folder/name).read_bytes()
            check(sha256(data).hexdigest() == digest,"changed original recording")
            return data
        result = {}
        base.arrivals.locate([],recording("client",r["log"]),
                             recording("requests.bin",r["joined"]["trace"]),
                             recording("polls.bin",r["clock"]["polls"]),
                             observer=lambda *args:result.update(reply_progress.progress(*args)))
        reply_progress.verify(result,r)
        out = dict(trial=r["pipeline_trial"],log=r["log"],trace=r["joined"]["trace"],result=result)
        print(json.dumps(out,sort_keys=True,separators=(",",":")))


def movement(rows):
    print("| Trial | Slot | Lane | Op | After send ≥ µs | Full exchanges | Same worker | Visits ≥ | Gap ≤ µs |")
    print("|---:|---:|---:|---|---:|---:|---:|---:|---:|")
    for r in rows:
        for x in r["segments"].get("progress",{}).get("samples",[]):
            j = x["slot"]
            op = "SET" if (j%20+j//20)%20 in (0,7,14) else "GET"
            print(f"| {r['pipeline_trial']} | {j:,} | {j%20+1} | {op} | {x['after_ns']//100/10:,.1f} | "
                  f"{x['peers']} | {x['same']} | {x['visits']} | {(x['blind_ns']+99)//100/10:,.1f} |")


def latency(rows):
    print("| Trial | MSS | Traced | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | "
          "Passing seconds | Worst second µs |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        g = r["GET"]
        print(f"| {r['pipeline_trial']} | {r['segments']['tcp'][0][2]:,} | "
              f"{'yes' if 'joined' in r else 'no'} | {g['p99_ns']/1e3:,.1f} | "
              f"{g['rtt_p99_ns']/1e3:,.1f} | {r['SET']['p99_ns']/1e3:,.1f} | "
              f"{base.probes.misses(r):,} | {sum(w['late'] <= 68 for w in r['windows'])} | "
              f"{max(w['p99_ns'] for w in r['windows'])/1e3:,.1f} |")


def widths(rows):
    print("| Trial | 1 KiB µs | Late | 4 KiB µs | Late | 8 KiB µs | Late | "
          "Received segments | Sent segments | Client socket retransmits |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        x = r["segments"]
        cells = [f"{p99/1e3:,.2f} | {late:,}" for _,late,p99 in x["classes"]]
        cells.extend(f"{sum(t[j] for t in x['tcp']):,}" for j in (7,8,10))
        print(f"| {r['pipeline_trial']} | " + " | ".join(cells) + " |")


def delivery(rows):
    print("| Trial | Op | RTT ≥250 | Gap ≥250 | Last incomplete ≥250 | Minus gap | "
          "Matched | Missing | Partial | Invalid | Before RX ≥250 | After RX ≥250 |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        for name in NAMES:
            if "groups" not in r["segments"]:
                continue
            g = r["segments"]["groups"][name]
            fields = ("n","gap","last","without_gap","matched","missing","partial","invalid","before","after")
            print(f"| {r['pipeline_trial']} | {name.upper()} | " +
                  " | ".join(f"{g[k]:,}" for k in fields) + " |")


def admission(rows):
    print("| Trial | Slot | Before admission ≥ µs | At server µs | After send ≥ µs | Read attempts | Max gap µs |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        origin = r["segments"].get("progress",{}).get("origin")
        if not origin:
            continue
        server = reply_progress.longest(r["arrivals"])["server"]
        s = server["request"]
        tail = "— | —"
        if "receive" in origin:
            calls,gap = origin["receive"][:2]
            tail = f"{calls:,} | {(gap+99)//100/10:,.1f}"
        print(f"| {r['pipeline_trial']} | {origin['slot']:,} | {origin['before_ns']//100/10:,.1f} | "
              f"{(s[12]-s[5])/1000:,.1f} | {server['after_ns']//100/10:,.1f} | {tail} |")


def post(rows):
    print("| Trial | Slot | After send ≥ µs | Read attempts | Max gap µs | "
          "Last incomplete after send ≥ µs | RX after send ≥ µs | RX to finish ≤ µs |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        for x in r["segments"].get("progress",{}).get("samples",[]):
            sample = x["receive"]
            end = x["finish"]
            begin = end-x["after_ns"]
            kind,lo,hi = classify(sample,x["start"],end)
            tail = "— | —"
            if kind == "matched":
                tail = f"{max(0,lo-begin)//100/10:,.1f} | {(end-lo+99)//100/10:,.1f}"
            print(f"| {r['pipeline_trial']} | {x['slot']:,} | {x['after_ns']//100/10:,.1f} | "
                  f"{sample[0]:,} | {sample[1]/1e3:,.1f} | {max(0,sample[2]-begin)//100/10:,.1f} | {tail} |")


def service(rows):
    print("| Trial | KiB | Free GETs | Late | Scheduled µs | Server µs | Outside µs | "
          "Read µs | Without read µs |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "joined" not in r:
            continue
        for size,g in zip((1,4,8),r["joined"]["free"],strict=True):
            ranks = [f"{g['times'][k][1]/1000:.1f}"
                     for k in ("elapsed","server","outside","io","without_io")]
            print(f"| {r['pipeline_trial']} | {size} | {g['n']:,} | {g['late']:,} | " +
                  " | ".join(ranks) + " |")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--collect",type=Path)
    mode.add_argument("--previous",action="store_true")
    mode.add_argument("--rebuild-previous",type=Path)
    cli.add_argument("--results",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    if args.previous:
        movement(previous())
    elif args.rebuild_previous:
        rebuild_previous(args.rebuild_previous)
    elif args.collect:
        print(json.dumps(collect(args.collect),sort_keys=True,separators=(",",":")))
    else:
        rows = list(map(json.loads,args.results.read_text().splitlines()))
        verify(rows)
        for func in TABLES:
            func(rows)
            print()


TABLES = (latency,widths,service,base.reads,base.pipe_report.sensitivity,
          delivery,base.origins,admission,movement,post,base.writes)
if __name__ == "__main__":
    main()
