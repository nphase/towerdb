# SPDX-License-Identifier: BUSL-1.1
"""Check GET progress and SET completion on two independent hosts."""
import argparse
from array import array
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path
from statistics import median

import pipe_report
import pipe_overlap
import pipe_controls
from cycle_ledger import layout, stream, width
from durable_report import check
from pcie_queue import charge, union
from pcie_trace import REQUEST, durations
from pipe_timing import TARGET, offsets
from pipe_pair import POLICIES, PROBE_CASES
from wire_hosts import same_pair

ARCHIVE = pipe_report.ARCHIVE.with_name("probes.jsonl")
ORDER = list(PROBE_CASES)
GET = ("get_server","get_queue","get_read")
SET = ("set_server","set_queue")
CHECK = ("check","after_check","read_overlap")
STAGES = GET+SET+CHECK


def policy(row):
    return PROBE_CASES[ORDER[row["pipeline_trial"]-1]]


def counters(row,*,expected=None):
    mode,publish,early = POLICIES[expected or policy(row)]
    m = row["info"]
    expected = dict(queued_probe_gets=int(mode != "queued"),probe_scan=int(mode == "probe-scan"),
                    publish_during_gets=int(publish),early_probes=int(early),group_probes=0,
                    maintenance_gets=0,independent_gets=0,reclaim_probes=0,overwrite_cache_mib=0,
                    cache_mib=0,work_budgets=1,ttl_probes=0,ttl_reclaim=0,
                    queued_commit_gets=1,coalesce_reclaim=1)
    check(all(m[k] == v for k,v in expected.items()),"different GET or publication policy")
    for o,ledger in zip(m["owners"],row["model"],strict=True):
        for enabled,keys in (
                (mode != "queued",("ring_queued_probe_gets","ring_queued_probe_reads")),
                (mode == "probe-scan",("ring_probe_scan_gets","ring_probe_scan_checks")),
                (publish,("overlap_publications","overlap_readers","overlap_unchecked",
                          "overlap_conflicts","overlap_checked_prefix")),
                (early,("early_probe_reads","early_probe_cached"))):
            check(all((k in o) == enabled and type(o.get(k,0)) is int and o.get(k,0) >= 0
                      for k in keys),"wrong policy counters")
        checks = o["probe_reads"]
        resumed = o.get("ring_queued_probe_gets",0)
        check(o["ttl_probe_reads"] == 0 and 0 <= o.get("early_probe_reads",0) <= checks
              <= ledger["writes"]-o["joined_sets"] and o["joined_sets"] >= 0 and
              o["ring_async_commits"] > 0 and o["ring_relocated_pages"] > 0 and
              o.get("early_probe_cached",0) == 0 and
              o.get("ring_queued_probe_reads",0) <= min(resumed,o["gets_during_probe"]) and
              resumed <= 7*checks and 0 <= o["gets_during_probe"] <= o["async_gets"] and
              o.get("ring_probe_scan_gets",0) <= min(resumed,o.get("ring_probe_scan_checks",0)) and
              o.get("ring_probe_scan_checks",0) <= 15*checks and
              o.get("overlap_checked_prefix",0) <= o.get("overlap_unchecked",0) and
              o.get("overlap_publications",0) <= checks and
              o.get("overlap_publications",0) <= o.get("overlap_readers",0)
              <= o.get("overlap_publications",0)*m["read_depth"],"impossible owner counts")


def intervals(row,raw):
    """All intervals below are measured on the storage owner or its reply origin."""
    check(sha256(raw).hexdigest() == row["joined"]["trace"] and
          len(raw) == row["LOAD"]["completed"]*REQUEST.size,"wrong server recording")
    reads = [[] for _ in range(4)]
    values = {k:array("Q") for k in STAGES}
    checks = [0]*4
    for s in REQUEST.iter_unpack(raw):
        kind,owner = s[2],s[4]
        server = s[12]-s[5]
        queue = s[6]-(s[16] or s[5])
        if kind == 1:
            if s[7]:
                reads[owner].append((s[7],s[8]))
            values["get_server"].append(server)
            values["get_queue"].append(queue)
            values["get_read"].append(s[8]-s[7])
        else:
            check(kind == 2,"unknown operation")
            values["set_server"].append(server)
            values["set_queue"].append(queue)
    # A pending read waiting for polling can occupy a DMA slot. Merge
    # concurrent reads on this owner before charging that time to a SET.
    check([len(v) for v in reads] == row["joined"]["reads"],"different read counts")
    active = list(map(union,reads))
    del reads
    ends = [[b for _,b in windows] for windows in active]
    for s in REQUEST.iter_unpack(raw):
        if not s[13]:
            continue
        i,start,end = s[4],s[14],s[7]
        check(s[2] == 2 and s[6] <= s[13] <= start <= end,"invalid SET check")
        checks[i] += 1
        overlap = [0]
        charge(overlap,active[i],ends[i],start,end)
        check(0 <= overlap[0] <= end-start,"double counted GET interval")
        values["check"].append(start-s[13])
        values["after_check"].append(end-start)
        values["read_overlap"].append(overlap[0])
    result = dict(checks=checks)
    for k,v in values.items():
        n = len(v)
        check(n > 0,"empty interval class")
        result[k] = [n,sum(v),sorted(v)[n-1-n//100],max(v),n-v.count(0)]
    return result


def intersects(activity,begin,end):
    spans,ends = activity
    i = bisect_right(ends,begin)
    return i < len(spans) and spans[i][0] < end


def delayed(row,folder):
    """Retain first misses and classify long reads on previously idle connections."""
    raw = (folder/"requests.bin").read_bytes()
    client = (folder/"client").read_bytes()
    check(sha256(raw).hexdigest() == row["joined"]["trace"] and
          sha256(client).hexdigest() == row["log"],"changed prefix recording")
    order = offsets(raw,row["LOAD"]["completed"])
    workload = stream(row["plan"]["keys"],len(order))
    writes = pipe_overlap.activity(raw,6,11)
    all_writes = union(v for spans,_ in writes for v in spans)
    across = (all_writes,[b for _,b in all_writes])
    slow = [dict(reads=0,long=0,late=0,local_clear=0,all_clear=0) for _ in range(3)]
    previous = [0]*20
    lanes = [[] for _ in range(20)]
    done = set()
    lines = (v for v in client.splitlines() if v.startswith(b"CLIENT "))
    for j,line in zip(range(len(order)),lines,strict=True):
        i = j%20
        _,lane,seq,op,a,b,c = line.split()
        due,sent,end = int(a),int(b),int(c)
        free = previous[i] <= due
        check(max(previous[i],due) <= sent <= end,"serial order")
        previous[i] = end
        if i in done and (not free or op == b"SET"):
            continue
        s = REQUEST.unpack_from(raw,order[j])
        check(s[:3] == (int(lane),int(seq),1 if op == b"GET" else 2),"wrong prefix")
        if i not in done:
            lanes[i].append([due,sent,end,*s])
            if op == b"GET" and end-due >= TARGET:
                done.add(i)
        if free and s[2] == 1 and s[7]:
            x = slow[width(workload[j][0])]
            x["reads"] += 1
            if s[8]-s[7] >= TARGET:
                x["long"] += 1
                # Server and client durations use different clocks. Verify
                # the actual deadline separately before counting a miss.
                if end-due >= TARGET:
                    x["late"] += 1
                    x["local_clear"] += not intersects(writes[s[4]],s[7],s[8])
                    x["all_clear"] += not intersects(across,s[7],s[8])
    return dict(prefixes=lanes,slow=slow)


def first_reads(row):
    """Validate every preceding exchange and return the first misses, if any."""
    plan,lanes = row["plan"],row["prefixes"]
    count = row["LOAD"]["completed"]
    check(len(lanes) == 20 and all(0 < len(v) <= count//20 for v in lanes),"incomplete prefix")
    owners = layout(plan["keys"])
    workload = stream(plan["keys"],count)
    hits = []
    for i,lane in enumerate(lanes):
        previous = ready = 0
        for seq,(due,sent,end,*s) in enumerate(lane):
            j = seq*20+i
            key,put = workload[j]
            check(s[:5] == [i+1,seq,1+put,row["joined"]["origins"][i],owners[key]] and
                  due == j*10**9//plan["rate"] and max(due,previous) <= sent <= end and
                  ready <= s[5],"invalid prefix order or timing")
            spans = durations(s)
            if not put and end-due >= TARGET:
                check(seq+1 == len(lane),"prefix continued past first late GET")
                hits.append(dict(slot=j,elapsed=end-due,blocked=max(0,previous-due),
                                 dispatch=sent-due,rtt=end-sent,server=sum(spans),
                                 queue=spans[2],read=spans[5]))
            elif seq+1 == len(lane):
                check(j+20 >= count,"prefix ended before first late GET")
            previous,ready = end,s[11]
    return hits


def verify_recording(row):
    x = row["intervals"]
    owners = row["info"]["owners"]
    check(set(x) == {*STAGES,"checks"} and x["checks"] == [o["probe_reads"] for o in owners],
          "probe totals")
    for k in STAGES:
        n,total,p99,maximum,nonzero = x[k]
        expected = row["GET"]["samples"] if k in GET else (
                   row["SET"]["samples"] if k in SET else sum(x["checks"]))
        check(n == expected and all(type(v) is int and v >= 0 for v in x[k])
              and nonzero <= n and (p99 > 0) == (nonzero > n//100)
              and 0 <= p99 <= maximum and (maximum > 0) == (nonzero > 0)
              and max(nonzero,maximum+(n//100)*p99) <= total <= nonzero*maximum,
              "invalid interval totals")
    groups = row["joined"]["free"]+[row["joined"]["busy"]]
    for k,field in zip(GET,("server","queue","io"),strict=True):
        check(x[k][1] == sum(g["times"][field][0] for g in groups),"inconsistent GET time")
    check(x["check"][1]+x["after_check"][1]+x["set_queue"][1] <= x["set_server"][1] and
          x["get_read"][1]+x["get_queue"][1] <= x["get_server"][1] and
          x["get_read"][4] <= sum(row["joined"]["reads"]) and
          all(a <= b for a,b in zip(x["read_overlap"],x["after_check"],strict=True)),
          "inconsistent stage timing")
    pipe_overlap.verify(row,row["coincident"])
    for item,g in zip(row["slow"],row["joined"]["free"],strict=True):
        check(set(item) == {"reads","long","late","local_clear","all_clear"} and
              all(type(t) is int for t in item.values()) and
              0 <= item["all_clear"] <= item["local_clear"] <= item["late"] <= g["late"] and
              item["late"] <= item["long"] == g["times"]["io"][2] <= item["reads"] == g["reads"]
              and item["long"]-item["late"] <= g["negative"],"inconsistent slow reads")
    first_reads(row)


def check_extra(row):
    counters(row)
    for key in ("coincident","intervals","prefixes","slow"):
        check((key in row) == ("joined" in row),"missing or unexpected recording")
    if "joined" in row:
        verify_recording(row)


def collect(folder):
    row = pipe_report.collect(folder,probe_policies=True)
    if "joined" in row:
        row["intervals"] = intervals(row,(folder/"requests.bin").read_bytes())
        row["coincident"] = pipe_overlap.collect(row,folder)
        row.update(delayed(row,folder))
    check_extra(row)
    return row


def verify(rows):
    pipe_report.verify(rows,probe_policies=True)
    for row in rows:
        check_extra(row)
    check(len({r["digest"] for r in rows}) == 1,"different final versions")


def verify_controls(rows,controls):
    # Each schedule generates a fresh random salt for the boot markers.
    # Check continuity within each schedule and the remote client across
    # them. The markers deliberately cannot identify a VM across sessions.
    pipe_controls.verify(controls)
    same_pair(rows,required=True)
    check({r["binary"] for r in controls if r["remote"]} ==
          {r["client_binary"] for r in rows},"different control client")


def total(r,key):
    return sum(o.get(key,0) for o in r["info"]["owners"])


def misses(r):
    return sum(w["late"] for w in r["windows"])


def table(rows):
    print("| Trial | Policy | Trace | GET p99 | GET RTT p99 | SET p99 | Worst GET | Worst SET | "
          "Late GETs | Drain |")
    print("|---:|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        windows = r["windows"]
        print(f"| {r['pipeline_trial']} | {policy(r)} | {'yes' if 'joined' in r else 'no'} | "
              f"{r['GET']['p99_ns']/1e3:,.1f} | {r['GET']['rtt_p99_ns']/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {max(w['p99_ns'] for w in windows)/1e3:,.1f} | "
              f"{max(w['set_p99_ns'] for w in windows)/1e3:,.1f} | {misses(r):,} | "
              f"{r['LOAD']['drain_ns']/1e3:,.1f} |")


def comparisons(rows):
    blocks = [{policy(r):r for r in rows[i:i+5]} for i in range(0,20,5)]
    print("| Change | GET p99 µs | SET p99 µs | Late GETs | Worst GET second µs | Worst SET second µs |")
    print("|---|---:|---:|---:|---:|---:|")
    fields = (lambda r:r["GET"]["p99_ns"]/1e3,lambda r:r["SET"]["p99_ns"]/1e3,
              misses,lambda r:max(w["p99_ns"] for w in r["windows"])/1e3,
              lambda r:max(w["set_p99_ns"] for w in r["windows"])/1e3)
    for prev,new in (("queued","probes"),("probes","scan"),("probes","publish"),("publish","early")):
        cells = []
        for f in fields:
            delta = [f(b[new])-f(b[prev]) for b in blocks]
            cells.append(f"{median(delta):+,.1f} ({sum(d < 0 for d in delta)}/4)")
        print(f"| {prev} → {new} | " + " | ".join(cells) + " |")


def activity(rows):
    print("| Trial | Policy | Checks | Early | GETs during check | Resumed | Scanned past head | "
          "Overlapping writes | Joined SETs | Cleaning commits |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    fields = ("probe_reads","early_probe_reads","gets_during_probe","ring_queued_probe_gets",
              "ring_probe_scan_gets","overlap_publications","joined_sets","ring_async_commits")
    for r in rows:
        cells = " | ".join(f"{total(r,k):,}" for k in fields)
        print(f"| {r['pipeline_trial']} | {policy(r)} | {cells} |")


def stages(rows):
    print("| Trial | Policy | GET server µs | GET read µs | GET queue µs | Queue s | "
          "During check s | SET server µs | After check µs | After check s | With GET s |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "joined" not in r:
            continue
        x = r["intervals"]
        print(f"| {r['pipeline_trial']} | {policy(r)} | {x['get_server'][2]/1e3:,.1f} | "
              f"{x['get_read'][2]/1e3:,.1f} | {x['get_queue'][2]/1e3:,.1f} | "
              f"{x['get_queue'][1]/1e9:.3f} | {r['coincident']['probe_ns']/1e9:.3f} | "
              f"{x['set_server'][2]/1e3:,.1f} | {x['after_check'][2]/1e3:,.1f} | "
              f"{x['after_check'][1]/1e9:.3f} | {x['read_overlap'][1]/1e9:.3f} |")


def first_table(rows):
    print("| Trial | Policy | Connections | Last due ms | Prior busy | Dispatch ≥250 | "
          "RTT ≥250 | Server ≥250 | Read ≥250 |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "joined" not in r:
            continue
        hits = first_reads(r)
        last = max((h["slot"]*1000/r["plan"]["rate"] for h in hits),default=0)
        counts = [sum(h[k] >= TARGET for h in hits) for k in ("dispatch","rtt","server","read")]
        print(f"| {r['pipeline_trial']} | {policy(r)} | {len(hits)} | {last:.3f} | "
              f"{sum(h['blocked'] > 0 for h in hits)} | " + " | ".join(map(str,counts)) + " |")


def read_table(rows):
    print("| Trial | Policy | 1 KiB | 4 KiB | 8 KiB | Total | No SET on owner | No SET on any owner |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "joined" not in r:
            continue
        counts = [x["late"] for x in r["slow"]]
        counts += [sum(x[k] for x in r["slow"]) for k in ("late","local_clear","all_clear")]
        print(f"| {r['pipeline_trial']} | {policy(r)} | " + " | ".join(f"{n:,}" for n in counts) + " |")


TABLES = (table,comparisons,activity,stages,first_table,read_table)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--collect",type=Path)
    cli.add_argument("--results",type=Path,default=ARCHIVE)
    cli.add_argument("--controls",type=Path)
    args = cli.parse_args()
    if args.collect:
        print(json.dumps(collect(args.collect),separators=(",",":"),sort_keys=True))
    else:
        rows = list(map(json.loads,args.results.read_text().splitlines()))
        verify(rows)
        for generate in TABLES:
            generate(rows)
            print()
        if args.controls:
            controls = list(map(json.loads,args.controls.read_text().splitlines()))
            verify_controls(rows,controls)
            pipe_controls.table(controls)
