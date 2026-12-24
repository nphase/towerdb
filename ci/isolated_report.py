# SPDX-License-Identifier: BUSL-1.1
"""Validate the independent target and pair retry decisions with actual cleaning."""
import argparse
from bisect import bisect_left
from functools import lru_cache
from hashlib import sha256
import json
from pathlib import Path
import re

import pipe_report
from cycle_ledger import SIZES, stream, width, write_volume
from dispatch_report import percentile
from durable_report import check
import isolated_arrivals as arrivals
from isolated_hosts import ARMS, SIZE
from pcie_trace import REQUEST
from pcie_wait import dispatch_bound
from pipe_timing import TARGET, join, offsets
import probe_hosts as probes
import qpair_report as polls
from wire_hosts import same_pair

ORDER = [case for case,_ in ARMS]
ARCHIVE = polls.ARCHIVE.with_name("isolated.jsonl")
SAVINGS = (5,10,20,40)


@lru_cache(maxsize=1)
def widths(keys,n):
    return bytes(255 if put else width(i) for i,put in stream(keys,n))


def verify_sizes(row,client=None):
    schedule = widths(row["plan"]["keys"],row["LOAD"]["completed"])
    groups = [f"GET_{v}" for _,v in SIZES]
    check(max(row[k]["max_ns"] for k in groups) == row["GET"]["max_ns"] and
          all(sum(row[k+"_SUM"][field] for k in groups) == total
              for field,total in row["GET_SUM"].items()),"GET size totals")
    durations = [[] for _ in groups]
    if client is not None:
        lines = (line for line in client.splitlines() if line.startswith(b"CLIENT "))
        for size,line in zip(schedule,lines,strict=True):
            if size != 255:
                _,_,_,_,a,_,b = line.split()
                durations[size].append(int(b)-int(a))
    for size,key in enumerate(groups):
        h = row[key]
        check(schedule.count(size) == h["samples"] and
              0 <= h["p50_ns"] <= h["p99_ns"] <= h["p999_ns"] <= h["max_ns"],"GET size bin")
        if client is not None:
            times = sorted(durations[size])
            check(sum(times) == row[key+"_SUM"]["elapsed_ns"] and
                  percentile(times,9900) == h["p99_ns"],"GET size timing")


def direct_effect(row,client,data,intervals):
    """Hold other durations fixed. Classify each late GET exactly once by
    peak concurrent cleaning during its read. Count only recoverable misses."""
    activity = [(spans,[b for _,b in spans]) for spans in intervals]
    n = row["LOAD"]["completed"]
    index = offsets(data,n)
    late = [0]*5
    saved = [0]*5
    fixed = [0]*len(SAVINGS)
    lines = (line for line in client.splitlines() if line.startswith(b"CLIENT "))
    for j,line in zip(range(n),lines,strict=True):
        _,lane,seq,op,due,_,done = line.split()
        excess = int(done)-int(due)-TARGET
        if op != b"GET" or excess < 0:
            continue
        s = REQUEST.unpack_from(data,index[j])
        check(s[:3] == (int(lane),int(seq),1),"wrong request for late GET")
        a,b = s[7:9]
        peak = 0
        if a < b:
            peak = next((k for k in (4,3,2,1) if probes.intersects(activity[k],a,b)),0)
        late[peak] += 1
        if excess < b-a:
            saved[peak] += 1
            for i,us in enumerate(SAVINGS):
                fixed[i] += excess < us*1000
    return dict(late=late,saved=saved,fixed=fixed)


def verify_effect(row):
    x = row["effect"]
    late,saved,fixed = x["late"],x["saved"],x["fixed"]
    check(len(late) == len(saved) == 5 and len(fixed) == len(SAVINGS) and
          all(type(v) is int and v >= 0 for v in late+saved+fixed) and
          all(a >= b for a,b in zip(late,saved)) and
          sum(late) == probes.misses(row) and
          sum(late)-sum(saved) == row["joined"]["caps"]["late"][0] and
          fixed == sorted(fixed) and fixed[-1] <= sum(saved) and
          all(not late[k] or row["clock"]["wall"]["elapsed"][k] for k in range(1,5)),
          "inconsistent late GET overlap")


def reservations(cleaning,attempts):
    # Half-open owner intervals. The decision precedes the beginning of
    # the cleaner clock and release follows the recorded final barrier.
    results = []
    for (spans,_),events in zip(cleaning,attempts,strict=True):
        starts = [a for a,_ in spans]
        grants = []
        last = -1
        for kind,first,at,cpu,retries,gap in events:
            i = bisect_left(starts,at)
            check(last < i < len(spans) and (not i or spans[i-1][1] <= first),
                  "unmatched cleaner decision")
            grants.append([kind,first,at,cpu,retries,gap,*spans[i]])
            last = i
        results.append(grants)
    return results


def verify_grants(o,events,wait):
    previous = 0
    for kind,a,b,cpu,retries,gap,start,end in events:
        check(kind in ("L","T","U") and all(type(v) is int and v >= 0
              for v in (a,b,cpu,retries,gap,start,end)) and
              previous <= a <= b <= start <= end and
              (kind != "T" or b-a >= wait*1000) and
              ((retries and gap <= b-a <= gap*retries) or
               (not retries and kind == "U" and not cpu and not gap and a == b)),
              "invalid reservation timing")
        previous = end
    check((wait or not events) and len(events) <= o["ring_async_commits"] and
          sum(e[4] > 0 for e in events) == o["cleaner_deferred"] and
          sum(e[0] == "T" for e in events) == o["cleaner_elapsed"] and
          sum(e[0] == "U" for e in events) == o["cleaner_urgent"],"wrong reservation totals")


def verify_limit(cleaning,grants):
    # Remove only the actual bypass slices, including those issued without
    # a retry. A single bypass elsewhere cannot explain a third owner.
    ordinary = []
    for (spans,_),events in zip(cleaning,grants,strict=True):
        bypass = {(e[6],e[7]) for e in events if e[0] in ("T","U")}
        keep = [s for s in spans if s not in bypass]
        check(len(keep)+len(bypass) == len(spans),"unknown bypass interval")
        ordinary.append((keep,[]))
    end = max((b for spans,_ in cleaning for _,b in spans),default=0)
    wall = polls.occupancy(ordinary,0,end+1)
    check(not any(wall["elapsed"][3:]),"three ordinary cleaners active")


def verify_row(row,i,*,arms=ARMS):
    (name,_,trace,_,_),wait = arms[i-1]
    check(row["case"] == name and row["read_polls"] == 1 and "read_delay_us" not in row and
          ("clock" in row) == ("slow" in row) == ("grants" in row) == ("effect" in row) == trace and
          row["info"]["scratch_cleaner_delay_us"] == wait and
          row["info"]["scratch_device_pages"] == SIZE//4096,"wrong isolated fixture")
    pipe_report.verify_row(row,i,isolated=True)
    verify_sizes(row)
    check(len(row["windows"]) == 60 and all(
          (w["gets"],w["sets"],w["refused"]) == (6800,1200,0) and
          0 <= w["dispatch_p99_ns"] <= w["p99_ns"] for w in row["windows"]),
          "invalid one-second schedule")
    check(("control_arrivals" not in row or (not trace and row["control_arrivals"] == 1)) and
          ("arrivals" in row) == (trace or "control_arrivals" in row),"wrong client recording mode")
    if "arrivals" in row:
        arrivals.verify(row,row["arrivals"])
    probes.counters(row,expected="early")
    same_pair([row],required=True)
    target = row["target"]
    check(re.fullmatch("[0-9a-f]{64}",target["kernel"]) and
          target["kernel"] not in row["kernels"].values() and
          target["ns"] >= row["server_elapsed_ns"] and target["hz"] > 0,"target provenance")
    for v in (target["scheduler"],row["owner_scheduler"]):
        check(len(v) == 3 and all(type(n) is int and n >= 0 for n in v) and v[0] > 0,"invalid scheduler")
    io = target["io"]
    for op,verb in (("read","read"),("write","written")):
        n = io["num_"+op+"_ops"]
        size = io["bytes_"+verb]
        check(n > 0 and size >= 4096*n and not size%4096 and io[op+"_latency_ticks"] > 0,
              "invalid target operation count")
    check(io["num_read_ops"] >= sum(o["async_gets"] for o in row["info"]["owners"]) and
          io["num_write_ops"] >= row["info"]["commit_generations"]-4,"missing target work")
    # Each freshly initialized owner wrote a descriptor before target sampling.
    # The final INFO can include additional housekeeping after sampling ends.
    write_volume(row)
    check(io["bytes_written"] <= (row["info"]["pages_written"]-4)*4096,
          "unaccounted target writes")
    if trace:
        polls.verify_clock(row)
        verify_effect(row)
        check(len(row["grants"]) == 4,"missing cleaner owner")
    for j,o in enumerate(row["info"]["owners"]):
        n = o["ring_async_commits"]
        check(3 <= o["ring_min_free_pages"] < 32768 and n > 0 and
              0 <= o["cleaner_elapsed"] <= o["cleaner_deferred"] <= n and
              0 <= o["cleaner_urgent"] <= n-o["cleaner_elapsed"] and
              (wait or not (o["cleaner_urgent"] or o["cleaner_deferred"])), "invalid cleaner policy")
        if trace:
            verify_grants(o,row["grants"][j],wait)
    if trace and wait:
        elapsed = row["clock"]["wall"]["elapsed"]
        bypass_ns = sum(e[7]-e[6] for events in row["grants"] for e in events if e[0] in ("T","U"))
        check(elapsed[3]+2*elapsed[4] <= bypass_ns,"unexpected cleaner concurrency")


def collect(folder,*,arms=ARMS,observer=None):
    row = json.loads((folder/"verified").read_bytes())
    i = row["pipeline_trial"]
    check(i in range(1,len(arms)+1) and folder.name == arms[i-1][0][0],"isolated directory mismatch")
    traced = arms[i-1][0][2]
    client = (folder/"client").read_bytes()
    check(len(client) == row["size"] and sha256(client).hexdigest() == row["log"],"client changed")
    if traced:
        data = (folder/"requests.bin").read_bytes()
        row["joined"] = join(row,client,data)
        verify_sizes(row,client)
        row["slow"] = probes.delayed(row,folder)["slow"]
        row["clock"] = polls.observe(row,folder)
        decisions = []
        intervals = [[] for _ in range(5)]
        cleaning,_,wall = polls.history(folder,data,decisions,intervals=intervals)
        check(wall == row["clock"]["wall"],"changed maintenance history")
        row["grants"] = reservations(cleaning,decisions)
        if arms[i-1][1]:
            verify_limit(cleaning,row["grants"])
        row["effect"] = direct_effect(row,client,data,intervals)
    else:
        check(not any((folder/f).exists() for f in ("requests.bin","polls.bin","observers.bin"))
              and (b"\nCLIENT " in client) == ("control_arrivals" in row),"wrong control logs")
        if "control_arrivals" in row:
            verify_sizes(row,client)
    if traced or "control_arrivals" in row:
        row["arrivals"] = arrivals.analyze(row,client)
        if traced:
            arrivals.locate(row["arrivals"],client,data,(folder/"polls.bin").read_bytes(),observer=observer)
    verify_row(row,i,arms=arms)
    return row


def verify(rows,*,arms=ARMS):
    same_pair(rows,required=True)
    check(len({"control_arrivals" in r for r in rows if "joined" not in r}) == 1,
          "inconsistent control recording")
    check(len(rows) == 8 and len({r["log"] for r in rows}) == 8 and
          len({(r["target"]["kernel"],r["target"]["hz"],r["server_binary"],
                r["client_binary"],r["digest"]) for r in rows}) == 1,"different hosts, binaries or schedule")
    for i,row in enumerate(rows,1):
        verify_row(row,i,arms=arms)
    for field in ("polls","observers"):
        check(len({r["clock"][field] for r in rows if "clock" in r}) == 4,"duplicate clock")
    check(len({r["joined"]["trace"] for r in rows if "joined" in r}) == 4,"duplicate trace")


def latency(rows):
    print("| Trial | Wait µs | Traced | GET p99 µs | RTT p99 µs | SET p99 µs | Late GETs | "
          "Peak backlog | Worst second µs | Passing seconds |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        g,w = r["GET"],r["windows"]
        print(f"| {r['pipeline_trial']} | {r['info']['scratch_cleaner_delay_us']} | "
              f"{'yes' if 'clock' in r else 'no'} | {g['p99_ns']/1e3:,.1f} | {g['rtt_p99_ns']/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {probes.misses(r):,} | {max(v['backlog'] for v in w):,} | "
              f"{max(v['p99_ns'] for v in w)/1e3:,.1f} | {sum(v['late'] <= v['gets']//100 for v in w)} |")


def overlap(rows):
    print("| Trial | Slices | Fewest per owner | Min free pages | Deferred | Timed out | Urgent | "
          "Owner seconds | 3+ owners ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        owners = r["info"]["owners"]
        commits = [o["ring_async_commits"] for o in owners]
        cells = [sum(commits),min(commits),min(o["ring_min_free_pages"] for o in owners)]
        cells.extend(probes.total(r,"cleaner_"+k) for k in ("deferred","elapsed","urgent"))
        tail = "— | —"
        if "clock" in r:
            x = r["clock"]["wall"]
            tail = f"{sum(x['occupied'])/1e9:.3f} | {sum(x['elapsed'][3:])/1e6:,.2f}"
        print(f"| {r['pipeline_trial']} | " + " | ".join(f"{v:,}" for v in cells) + f" | {tail} |")


def waits(rows):
    print("| Trial | Waits | Total ms | Median µs | p99 µs | Max µs | ≥250 µs | "
          "Gap ≥250 µs | Wall − CPU ≥250 µs | CPU ≥90% when late |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        events = [e for grants in r.get("grants",[]) for e in grants if e[4]]
        if not events:
            continue
        elapsed = [e[2]-e[1] for e in events]
        _,median,p99,maximum,total = polls.summary(elapsed)
        long = [e for e in events if e[2]-e[1] >= 250000]
        counts = [len(long),sum(e[5] >= 250000 for e in long),
                  sum(e[2]-e[1]-e[3] >= 250000 for e in long),
                  sum(e[3]*10 >= 9*(e[2]-e[1]) for e in long)]
        print(f"| {r['pipeline_trial']} | {len(events):,} | {total/1e6:,.2f} | "
              f"{median/1e3:,.1f} | {p99/1e3:,.1f} | {maximum/1e3:,.1f} | " +
              " | ".join(f"{v:,}" for v in counts) + " |")


def storage(rows):
    print("| Trial | Target reads | Mean µs | Target writes | Mean µs | Target run queue ms | "
          "DB run queue ms | DB retransmits | Client retransmits |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        t = r["target"]
        cells = []
        for op in ("read","write"):
            io = t["io"]
            n = io["num_"+op+"_ops"]
            cells.append(f"{n:,} | {1e6*io[op+'_latency_ticks']/n/t['hz']:.2f}")
        print(f"| {r['pipeline_trial']} | " + " | ".join(cells) +
              f" | {t['scheduler'][1]/1e6:,.2f} | {r['owner_scheduler'][1]/1e6:,.2f} | "
              f"{r['server_retransmits']} | {r['client_retransmits']} |")


def writes(rows):
    print("| Trial | Key + value bytes | Target pages | INFO pages less init | Relocated | "
          "Generation pages less init | Target / payload | Reopen ms | Checked |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        info = r["info"]
        written = r["target"]["io"]["bytes_written"]
        payload,_ = write_volume(r)
        moved = sum(o["ring_relocated_pages"] for o in info["owners"])
        print(f"| {r['pipeline_trial']} | {payload:,} | {written//4096:,} | {info['pages_written']-4:,} | "
              f"{moved:,} | {info['commit_generations']-4:,} | {written/payload:.3f}× | "
              f"{r['reopen_ns']/1e6:,.2f} | {r['checked']:,} |")


def reads(rows):
    print("| Trial | Reads | Read p99 µs | Long | Empty ≥250 | Gap ≥250 | "
          "No peers | Peers | No read | No queue or read | No server |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "clock" not in r:
            continue
        x,t = r["clock"],r["joined"]
        g = x["groups"]["long"]
        _,a,b = polls.matched(x)
        extra = sum(v["times"]["without_server"][2] for v in t["free"]+[t["busy"]])
        print(f"| {r['pipeline_trial']} | {sum(x['reads']):,} | {x['times']['read'][2]/1e3:,.1f} | "
              f"{g['n']:,} | {g['past']:,} | {g['long_gap']:,} | {a:.2f}% | {b:.2f}% | "
              f"{t['caps']['late'][0]:,} | {x['residual']['no_queue'][0]:,} | {extra:,} |")


def direct(rows):
    print("| Trial | Late GETs | 3+ exposed | Remove 3+ | Remove 2+ | Remove 1+ | " +
          " | ".join(f"Save {us} µs" for us in SAVINGS) + " |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "effect" not in r:
            continue
        x = r["effect"]
        n = sum(x["late"])
        cells = [n,sum(x["late"][3:])]
        cells.extend(n-sum(x["saved"][k:]) for k in (3,2,1))
        cells.extend(n-v for v in x["fixed"])
        print(f"| {r['pipeline_trial']} | " + " | ".join(f"{v:,}" for v in cells) + " |")


def sizes(rows):
    print("| Trial | 1 KiB µs | 4 KiB µs | 8 KiB µs | Late behind replies | RTT ≥250 | "
          "Combined only | Server alone | Outside alone | Both |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        g = r["GET_LATE"]
        cells = [f"{r[f'GET_{size}']['p99_ns']/1e3:,.1f}" for size in (1024,4096,8192)]
        cells.extend((f"{g['blocked']:,}",f"{g['rtt_only']+g['both']:,}"))
        if "joined" in r:
            groups = r["joined"]["free"]+[r["joined"]["busy"]]
            cells.extend(f"{sum(x[k] for x in groups):,}" for k in ("combined","server","outside","both"))
        else:
            cells.extend(["—"]*4)
        print(f"| {r['pipeline_trial']} | " + " | ".join(cells) + " |")


def wait_bounds(w):
    floor,n,budget,minimum = dispatch_bound(dict(w,samples=w["gets"]),[w],13_000_000)
    # Each of the top n dispatches can spend at most the entire second's
    # non-blocking dispatch budget on work other than waiting for a reply.
    lower = max(0,floor-budget)
    check(n*lower <= w["blocked_ns"] and 13_000_000*minimum <= w["blocked_ns"],
          "prior wait exceeds tracked time")
    return lower,minimum,min(w["p99_ns"],w["rtt_p99_ns"]+budget)


def bursts(rows):
    print("| Trial | Second | Late | GET p99 ms | Dispatch p99 ms | RTT p99 ms | "
          "Prior p99 ≥ ms | Waits ≥13 ms, at least | Without prior p99 ≤ ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        for w in r["windows"]:
            if w["p99_ns"] < 1_000_000:
                continue
            lower,minimum,upper = wait_bounds(w)
            print(f"| {r['pipeline_trial']} | {w['second']} | {w['late']:,} | {w['p99_ns']/1e6:.3f} | "
                  f"{w['dispatch_p99_ns']/1e6:.3f} | {w['rtt_p99_ns']/1e6:.3f} | "
                  f"{lower//1000/1000:.3f} | {minimum:,} | {(upper+999)//1000/1000:.3f} |")


def origins(rows):
    print("| Trial | Second | Lane | First slot | Op | RTT µs | Admission to send µs | "
          "After send ≥ µs | GET waited µs |")
    print("|---:|---:|---:|---:|---|---:|---:|---:|---:|")
    for r in rows:
        windows = [w for w in r.get("arrivals",[]) if w["peak"]]
        if not windows:
            continue
        w = max(windows,key=lambda v:v["peak"]["prior_ns"])
        q = w["peak"]
        slot,op,_,start,end = q["first"]
        stages = "— | —"
        if "server" in q:
            s = q["server"]["request"]
            stages = f"{(s[12]-s[5])/1e3:,.1f} | {q['server']['after_ns']//100/10:,.1f}"
        print(f"| {r['pipeline_trial']} | {w['second']} | {q['lane']} | {slot:,} | {op} | "
              f"{(end-start)/1e3:,.1f} | {stages} | {q['prior_ns']/1e3:,.1f} |")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--collect",type=Path)
    cli.add_argument("--results",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    if args.collect:
        print(json.dumps(collect(args.collect),sort_keys=True,separators=(",",":")))
    else:
        rows = list(map(json.loads,args.results.read_text().splitlines()))
        verify(rows)
        for report in TABLES:
            report(rows)
            print()


TABLES = (latency,sizes,overlap,waits,storage,reads,direct,bursts,origins,writes)
if __name__ == "__main__":
    main()
