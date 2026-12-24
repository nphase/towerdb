# SPDX-License-Identifier: BUSL-1.1
"""Replay poll windows alongside a client ledger and owner maintenance history."""
import argparse
from array import array
from hashlib import sha256
import json
from pathlib import Path
from types import SimpleNamespace

import pipe_report
import probe_hosts as probes
from cycle_ledger import replay,stream,width
from durable_report import check
from owner_watch import snapshot
from pcie_trace import REQUEST, durations
from pipe_overlap import activity
from pipe_pair import schedule, PROBE_CASES
from pipe_timing import TARGET, CAPS, offsets, join
from qpair_clock import POLL, timing
import pipe_controls
from wire_hosts import same_pair

ORDER = list(schedule(SimpleNamespace(read_polls=True)))
TRIALS = [list(PROBE_CASES).index(c)+1 for c in ORDER]
ARCHIVE = pipe_report.ARCHIVE.with_name("polls.jsonl")
LOCAL = ARCHIVE.with_name("polls-local.jsonl")
CLEANERS = ARCHIVE.with_name("polls-cleaners.jsonl")
STAGES = ("before_empty","empty_call","until_poll","in_poll","after_callback")
FIELDS = (*STAGES,"read","max_gap","checks","zeros")
BUCKETS = ("long","free_late","no_set","no_cleaning","no_maintenance")
COUNTS = ("n","with_zero","past","tight","long_gap","in_call","after","minus_gap")


def classify(group,parts,p):
    # Each bucket contains a subset of the preceding one. A 10 us gap
    # threshold is descriptive and includes the initial submission.
    group["n"] += 1
    group["with_zero"] += p[6] > 0
    group["past"] += parts[0] >= TARGET
    group["tight"] += parts[0] >= TARGET and p[7] <= 10000
    group["long_gap"] += p[7] >= TARGET
    group["in_call"] += parts[3] >= TARGET
    group["after"] += parts[4] >= TARGET
    # The first gap starts before submission. Subtracting the entire
    # longest gap is deliberately generous to faster polling.
    group["minus_gap"] += sum(parts)-p[7] >= TARGET


def occupancy(cleaning,start,end,*,intervals=None):
    """Wall time at each cleaning concurrency, clipped to the server window."""
    check(len(cleaning) == 4 and start < end,"invalid cleaning window")
    events = []
    occupied = [0]*4
    for owner,(spans,_) in enumerate(cleaning):
        previous = 0
        for a,b in spans:
            check(previous <= a <= b,"overlapping cleaning on one owner")
            previous = b
            a,b = max(a,start),min(b,end)
            if a < b:
                occupied[owner] += b-a
                events.extend(((a,1),(b,-1)))
    cursor,active = start,0
    elapsed = [0]*5
    for at,change in sorted(events):
        elapsed[active] += at-cursor
        if intervals is not None and active and at > cursor:
            intervals[active].append((cursor,at))
        cursor = at
        active += change
        check(0 <= active <= 4,"invalid cleaning concurrency")
    check(not active,"unfinished cleaning interval")
    elapsed[0] += end-cursor
    return dict(elapsed=elapsed,occupied=occupied,duration=end-start)


def history(folder,raw,reservations=None,*,intervals=None):
    start = min(s[5] for s in REQUEST.iter_unpack(raw))
    end = max(s[12] for s in REQUEST.iter_unpack(raw))
    slices = []
    with (folder/"observers.bin").open("rb") as f:
        snapshot(f.fileno(),4,start,end-start,timing=True,slices=slices,reservations=reservations)
    def events(owner,allowed):
        pairs = [(v[0],v[-1]) for k,v in owner if k in allowed]
        return pairs,[b for _,b in pairs]
    cleaning,maintenance = [[events(o,allowed) for o in slices] for allowed in ("C","CEX")]
    return cleaning,maintenance,occupancy(cleaning,start,end,intervals=intervals)


def summary(values):
    data = sorted(values)
    n = len(data)
    return [data[0],data[(n-1)//2],data[n-1-n//100],data[-1],sum(values)]


def observe(row,folder):
    raw = (folder/"requests.bin").read_bytes()
    marks = (folder/"polls.bin").read_bytes()
    client = (folder/"client").read_bytes()
    count = row["LOAD"]["completed"]
    check(len(marks) == count*POLL.size and sha256(raw).hexdigest() == row["joined"]["trace"]
          and sha256(client).hexdigest() == row["log"],"inconsistent recording inputs")
    index = offsets(raw,count)
    cleaning,maintenance,wall = history(folder,raw)
    sets = activity(raw,6,11)
    previous = [0]*20
    groups = {k:dict.fromkeys(COUNTS,0) for k in BUCKETS}
    values = {k:array("Q") for k in FIELDS}
    reads = [0]*4
    # Classify at the instant of submission. Counting any intersection
    # would give longer reads more opportunities to enter a busy class.
    load = [[[[0,0,0] for _ in range(3)] for _ in range(4)] for _ in range(2)]
    keys = stream(row["plan"]["keys"],count)
    strata = {}
    # Keep actual dispatch, prior exchanges and non-queue work fixed.
    # Use every late GET, including misses with no asynchronous read.
    no_queue = [0]*len(CAPS)
    queue_only = 0
    examples = {}
    lines = (line for line in client.splitlines() if line.startswith(b"CLIENT "))
    for j,line in zip(range(count),lines,strict=True):
        _,lane,seq,op,a,_,c = line.split()
        due,finish = int(a),int(c)
        i = j%20
        free = previous[i] <= due
        previous[i] = finish
        place = index[j]
        s = REQUEST.unpack_from(raw,place)
        check(s[:3] == (int(lane),int(seq),1 if op==b"GET" else 2),"poll lane mismatch")
        p = POLL.unpack_from(marks,place//REQUEST.size*POLL.size)
        parts = timing(s,p)
        if op == b"GET" and finish-due >= TARGET:
            spans = durations(s)
            remaining = finish-due-spans[2]
            queue_only += remaining >= TARGET
            for k,cap in enumerate(CAPS):
                no_queue[k] += remaining-max(spans[5]-cap,0) >= TARGET
        if parts is None:
            continue
        owner,begin,end = s[4],s[7],s[8]
        reads[owner] += 1
        duration = end-begin
        active = [probes.intersects(c,begin,begin+1) for c in cleaning]
        own = int(active[owner])
        size = width(keys[j][0])
        cell = load[own][sum(active)-own][size]
        cell[0] += 1
        cell[1] += duration >= TARGET
        cell[2] += parts[0] >= TARGET
        if not own:
            stratum = (due//10**9,owner,size)
            pair = strata.setdefault(stratum,[0,0,0,0])
            k = 2 if any(active) else 0
            pair[k] += 1
            pair[k+1] += duration >= TARGET
        for k,v in zip(FIELDS,(*parts,duration,p[7],p[5],p[6]),strict=True):
            values[k].append(v)
        if duration < TARGET:
            continue
        classify(groups["long"],parts,p)
        if not free or finish-due < TARGET:
            continue
        classify(groups["free_late"],parts,p)
        if probes.intersects(sets[owner],begin,end):
            continue
        classify(groups["no_set"],parts,p)
        if probes.intersects(cleaning[owner],begin,end):
            continue
        classify(groups["no_cleaning"],parts,p)
        if not probes.intersects(maintenance[owner],begin,end):
            classify(groups["no_maintenance"],parts,p)
            for name,value in (("longest",duration),("gap",p[7]),("empty",parts[0])):
                if name not in examples or examples[name][0] < value:
                    examples[name] = [value,due,finish,list(s),list(p)]
    return dict(reads=reads,polls=sha256(marks).hexdigest(),
                observers=sha256((folder/"observers.bin").read_bytes()).hexdigest(),
                cleaning=[len(x[0]) for x in cleaning],groups=groups,
                times={k:summary(v) for k,v in values.items()},examples=examples,load=load,
                wall=wall,strata=[[*k,*v] for k,v in sorted(strata.items())],
                residual=dict(no_queue=no_queue,queue_only=queue_only))


def matched(x):
    """Weight both groups by the smaller sample count in each shared stratum."""
    weights = left = right = 0
    for _,_,_,a,b,c,d in x["strata"]:
        w = min(a,c)
        if w:
            left += w*b/a
            right += w*d/c
            weights += w
    check(weights > 0,"no common cleaning exposure")
    return weights,100*left/weights,100*right/weights


def check_load(row):
    x = row["clock"]
    w = x["wall"]
    wall,owners = w["elapsed"],w["occupied"]
    check(len(wall) == 5 and len(owners) == 4 and sum(wall) == w["duration"] > 0 and
          all(type(v) is int and 0 <= v <= w["duration"] for v in wall+owners) and
          sum(i*n for i,n in enumerate(wall)) == sum(owners),"unbalanced cleaning time")
    seen = set()
    counts = [[0]*4 for _ in range(3)]
    for sec,owner,size,a,b,c,d in x["strata"]:
        key = (sec,owner,size)
        check(key not in seen and all(type(n) is int for n in (*key,a,b,c,d)) and
              0 <= sec < row["plan"]["seconds"] and 0 <= owner < 4 and 0 <= size < 3 and
              0 <= b <= a and 0 <= d <= c and 0 < a+c <= row["plan"]["rate"],"wrong exposure")
        seen.add(key)
        for j,v in enumerate((a,b,c,d)):
            counts[size][j] += v
    load = x["load"][0]
    for i in range(3):
        check(counts[i] == load[0][i][:2]+[sum(v[i][k] for v in load[1:]) for k in (0,1)],
              "different peer totals")


def verify_clock(row):
    x,t = row["clock"],row["joined"]
    times,groups = x["times"],x["groups"]
    n = sum(x["reads"])
    check(n > 0 and x["reads"] == t["reads"] and set(times) == set(FIELDS)
          and x["cleaning"] == [o["ring_async_commits"] for o in row["info"]["owners"]] and
          all(len(bytes.fromhex(x[k])) == 32 for k in ("polls","observers")),"poll totals")
    for lo,mid,tail,hi,total in times.values():
        check(all(type(v) is int for v in (lo,mid,tail,hi,total)) and
              0 <= lo <= mid <= tail <= hi and n*lo+hi-lo <= total <= n*hi+lo-hi,
              "invalid poll distribution")
    all_groups = t["free"]+[t["busy"]]
    limits = x["residual"]
    alone = limits["queue_only"]
    residual = limits["no_queue"]
    minimum = sum(g["times"]["without_server"][2] for g in all_groups)
    check(type(alone) is int and minimum <= alone <= sum(g["late"] for g in all_groups) and
          len(residual) == len(CAPS) and residual == sorted(residual) and
          all(type(v) is int and minimum <= v <= min(alone,with_queue)
              for v,with_queue in zip(residual,t["caps"]["late"],strict=True)),
          "invalid residual GET counts")
    check(sum(times[k][4] for k in STAGES) == times["read"][4]
          == sum(g["times"]["io"][0] for g in all_groups) and
          times["checks"][4] >= n+times["zeros"][4] and
          all(hi <= read for k in STAGES for hi,read in zip(times[k],times["read"],strict=True)),
          "poll interval balance")
    check(set(groups) == set(BUCKETS) and groups["long"]["n"] ==
          sum(g["times"]["io"][2] for g in all_groups) and
          groups["free_late"]["n"] == sum(g["late"] for g in row["slow"]) and
          groups["no_set"]["n"] == sum(g["local_clear"] for g in row["slow"]),"different slow reads")
    prev = None
    for k in BUCKETS:
        g = groups[k]
        check(set(g) == set(COUNTS) and all(type(v) is int and 0 <= v <= g["n"] for v in g.values())
              and g["tight"] <= g["past"] <= g["with_zero"] and g["long_gap"]+g["tight"] <= g["n"]
              and (not prev or all(0 <= prev[f]-g[f] <= prev["n"]-g["n"] for f in COUNTS)),
              "invalid poll counts")
        prev = g
    check((times["read"][2] >= TARGET) == (groups["long"]["n"] > n//100) and
          (times["before_empty"][2] >= TARGET) == (groups["long"]["past"] > n//100) and
          (times["before_empty"][3] >= TARGET) == bool(groups["long"]["past"]),
          "invalid poll ranks")
    load = x["load"]
    cells = [cell for own in load for peers in own for cell in peers]
    check(len(load) == 2 and all(len(own) == 4 and all(len(peers) == 3 for peers in own) for own in load)
          and all(len(v) == 3 and all(type(a) is int for a in v)
                  and 0 <= v[2] <= v[1] <= v[0] for v in cells)
          and [sum(v) for v in zip(*cells,strict=True)] == [n,groups["long"]["n"],groups["long"]["past"]]
          and sum(v[0] for own in load[1] for v in own) <= n-groups["no_cleaning"]["n"],
          "inconsistent cleaning load")
    check_load(row)
    check(set(x["examples"]) == ({"longest","gap","empty"} if groups["no_maintenance"]["n"] else set()),
          "missing slow read examples")
    for k,(value,due,end,s,p) in x["examples"].items():
        parts = timing(s,p)
        slot = s[1]*20+s[0]-1
        check(parts and len(s) == 19 and 1 <= s[0] <= 20 and 0 <= slot < row["LOAD"]["completed"]
              and due == slot*10**9//row["plan"]["rate"] and end-due >= TARGET and
              TARGET <= sum(parts) <= times["read"][3] and
              value == dict(longest=sum(parts),gap=p[7],empty=parts[0])[k],"wrong read example")


def verify_local(row):
    trial,m = row["pipeline_trial"],row["info"]
    model,_,digest = replay(row)
    p = row["plan"]
    if "cleaner_trial" in row:
        i = row["cleaner_trial"]
        delay = 250 if i%4 in (2,3) else 0
        rate,seconds,added = 8000,12,100 if i >= 5 else 0
        check(i in range(1,9) and trial == (5 if (i-1)%4 < 2 else 16) and
              row["clock"]["times"]["read"][0] >= added*1000 and
              m["scratch_cleaner_delay_us"] == delay,"wrong cleaner policy")
        check(not delay or not any(row["clock"]["wall"]["elapsed"][3:]) or
              probes.total(row,"cleaner_elapsed")+probes.total(row,"cleaner_urgent") > 0,
              "unexplained cleaner concurrency")
        for o in m["owners"]:
            n = o["ring_async_commits"]
            check(3 <= o["ring_min_free_pages"] < 32768 and n > 0 and
                  0 <= o["cleaner_elapsed"] <= o["cleaner_deferred"] <= n+1 and
                  0 <= o["cleaner_urgent"] <= n+1-o["cleaner_elapsed"] and
                  (delay or not (o["cleaner_deferred"] or o["cleaner_urgent"])),
                  "invalid cleaner counts")
    else:
        rate,seconds,added = 4000,3,400 if trial in (5,20) else 0
        check("scratch_cleaner_delay_us" not in m,"unexpected cleaner comparison")
    n = rate*seconds
    check(len(row["windows"]) == seconds and
          all((w["second"],w["gets"],w["sets"],w["refused"]) == (i+1,17*rate//20,3*rate//20,0)
              for i,w in enumerate(row["windows"])),"invalid local schedule")
    check(trial in (1,5,16,20) and row["case"] == probes.ORDER[trial-1][0] and
          row["read_delay_us"] == added and
          (p["keys"],p["rate"],p["seconds"],p["clients"]) == (58000,rate,seconds,20) and
          row["LOAD"]["completed"] == n and row["GET"]["samples"] == 17*n//20 and
          row["SET"]["samples"] == 3*n//20 and not row["status"] and not row["CAPACITY"]["refused"] and
          m["scratch_pcie"] == m["cache_mib"] == m["storage_refusals"] == 0 and
          m["scratch_slot"] == 121+trial and m["native_mtls"] and m["durability"] == "durable" and
          m["queued_probe_gets"] == m["early_probes"] == m["publish_during_gets"] == (trial in (5,16))
          and row["checked"] == 58000 and row["model"] == model and row["digest"] == digest and
          row["verified_by_owner"] == [v["initial"] for v in model] and
          row["reopened"] >= m["commit_generations"],"invalid calibration fixture")
    pipe_report.verify_trace(row)


def verify_row(row,local):
    trial = row["pipeline_trial"]
    check(trial in TRIALS and row["read_polls"] == 1 and
          ("clock" in row) == ("joined" in row) == probes.ORDER[trial-1][2],"poll schedule")
    if local:
        verify_local(row)
    else:
        check("read_delay_us" not in row and "cleaner_trial" not in row and
              "scratch_cleaner_delay_us" not in row["info"],"local policy in SSD run")
        pipe_report.verify_row(row,trial,probe_policies=True)
        probes.check_extra(row)
    if "clock" in row:
        verify_clock(row)


def collect(folder,local):
    if local:
        row = json.loads((folder/"verified").read_bytes())
        client = (folder/"client").read_bytes()
        row["log"] = sha256(client).hexdigest()
        row["joined"] = join(row,client,(folder/"requests.bin").read_bytes())
        row["slow"] = probes.delayed(row,folder)["slow"]
    else:
        row = probes.collect(folder)
    check(row["case"] == folder.name,"different recording directory")
    if "joined" in row:
        row["clock"] = observe(row,folder)
    else:
        check(not any((folder/k).exists() for k in ("polls.bin","observers.bin")),
              "traced control")
    verify_row(row,local)
    return row


def verify(rows,local=False,cleaners=False):
    trials = [1,5,16,20] if local else TRIALS
    if cleaners:
        check(local and [r["cleaner_trial"] for r in rows] == list(range(1,9)),"wrong cleaner schedule")
        trials = [5,5,16,16]*2
    else:
        check(all("cleaner_trial" not in r for r in rows),"unexpected cleaner trial")
    check([r["pipeline_trial"] for r in rows] == trials and
          len({r["log"] for r in rows}) == len(rows) and len({r["digest"] for r in rows}) == 1,
          "wrong order or versions")
    traced = [r for r in rows if "clock" in r]
    check(len(traced) == len({r["clock"]["polls"] for r in traced}) ==
          len({r["joined"]["trace"] for r in traced}) ==
          len({r["clock"]["observers"] for r in traced}) == (8 if cleaners else 4),"duplicate or missing clocks")
    if not local:
        same_pair(rows,required=True)
        check(len({(r["server_binary"],r["client_binary"],r["info"]["scratch_device_pages"])
                   for r in rows}) == 1,"different server, client or media")
    for r in rows:
        verify_row(r,local)


def latency(rows):
    print("| Trial | Policy | Recorded | GET p99 µs | Worst second µs | SET p99 µs | Late GETs | Max GET ms |")
    print("|---:|---|---|---:|---:|---:|---:|---:|")
    for i,r in enumerate(rows,1):
        print(f"| {i} | {probes.policy(r)} | {'yes' if 'clock' in r else 'no'} | "
              f"{r['GET']['p99_ns']/1e3:,.1f} | {max(w['p99_ns'] for w in r['windows'])/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {probes.misses(r):,} | {r['GET']['max_ns']/1e6:,.3f} |")


def intervals(rows):
    print("| Trial | Policy | Reads | Read | Before empty | Empty call | Until poll | In poll | "
          "After callback | Longest gap | Checks p50 |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i,r in enumerate(rows,1):
        if "clock" in r:
            t = r["clock"]["times"]
            cells = " | ".join(f"{t[k][2]/1e3:.2f}" for k in ("read",*STAGES,"max_gap"))
            print(f"| {i} | {probes.policy(r)} | {sum(r['clock']['reads']):,} | {cells} | "
                  f"{t['checks'][1]:,} |")


def counts(rows):
    print("| Trial | Policy | Long | Free and late | No SET | No cleaning | No maintenance | "
          "Empty ≥250 | Tight | Gap ≥250 | Minus gap |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i,r in enumerate(rows,1):
        if "clock" in r:
            g = r["clock"]["groups"]
            values = [g[k]["n"] for k in BUCKETS]
            values.extend(g["no_maintenance"][k] for k in ("past","tight","long_gap","minus_gap"))
            print(f"| {i} | {probes.policy(r)} | " + " | ".join(f"{v:,}" for v in values)+" |")


def load_table(rows):
    print("| Own cleaning | Peers cleaning | Reads | Long | Empty ≥250 | 1 KiB long | 4 KiB long | "
          "8 KiB long |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for own in (0,1):
        for peers in range(4):
            cells = [r["clock"]["load"][own][peers] for r in rows if "clock" in r]
            totals = [[sum(v) for v in zip(*group,strict=True)] for group in zip(*cells,strict=True)]
            n,long,late = map(sum,zip(*totals,strict=True))
            if n:
                sizes = " | ".join(f"{100*b/a:.2f}%" if a else "—" for a,b,_ in totals)
                print(f"| {'yes' if own else 'no'} | {peers} | {n:,} | {100*long/n:.2f}% | "
                      f"{100*late/n:.2f}% | {sizes} |")


def calibration(rows):
    print("| Policy | Added µs | Reads | Minimum µs | Median µs | p99 µs | Long | Empty ≥250 | Gap ≥250 |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        x = r["clock"]
        g = x["groups"]["long"]
        cells = " | ".join(f"{t/1e3:.2f}" for t in x["times"]["read"][:3])
        print(f"| {probes.policy(r)} | {r['read_delay_us']} | {sum(x['reads']):,} | {cells} | "
              f"{g['n']:,} | {g['past']:,} | {g['long_gap']:,} |")


def concurrency(rows):
    print("| Trial | Seconds observed | Owner seconds | None | One | Two | Three | Four | "
          "Weight | No peers | With peers |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i,r in enumerate(rows,1):
        if "clock" in r:
            w = r["clock"]["wall"]
            n,left,right = matched(r["clock"])
            cells = " | ".join(f"{t/1e9:.3f}" for t in (w["duration"],sum(w["occupied"]),*w["elapsed"]))
            print(f"| {i} | {cells} | {n:,} | {left:.2f}% | {right:.2f}% |")


def residuals(rows):
    print("| Trial | Policy | Observed | No queue | Read ≤100 | No read | No queue, read ≤100 | "
          "Neither | No server |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    index = CAPS.index(100_000)
    for i,r in enumerate(rows,1):
        if "clock" in r:
            t = r["joined"]
            limits = r["clock"]["residual"]
            left = sum(g["times"]["without_server"][2] for g in t["free"]+[t["busy"]])
            values = [probes.misses(r),limits["queue_only"],t["caps"]["late"][index],
                      t["caps"]["late"][0],limits["no_queue"][index],limits["no_queue"][0],left]
            print(f"| {i} | {probes.policy(r)} | " + " | ".join(f"{v:,}" for v in values)+" |")


TABLES = (latency,intervals,counts,load_table,concurrency,residuals)


def cleaner_table(rows):
    print("| Trial | Read delay µs | Wait µs | Slices | Deferred | Timed out | Urgent | Min free pages | "
          "3+ owners ms | Read p99 µs | GET p99 µs | Late GETs | SET p99 µs |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        x,m = r["clock"],r["info"]
        counts = [sum(x["cleaning"])]
        counts.extend(probes.total(r,"cleaner_"+k) for k in ("deferred","elapsed","urgent"))
        counts.append(min(o["ring_min_free_pages"] for o in m["owners"]))
        totals = " | ".join(f"{v:,}" for v in counts)
        print(f"| {r['cleaner_trial']} | {r['read_delay_us']} | {m['scratch_cleaner_delay_us']} | {totals} | "
              f"{sum(x['wall']['elapsed'][3:])/1e6:.2f} | {x['times']['read'][2]/1e3:,.1f} | "
              f"{r['GET']['p99_ns']/1e3:,.1f} | {probes.misses(r):,} | {r['SET']['p99_ns']/1e3:,.1f} |")
    print()
    print("| Trial | Peak backlog | Dispatch p99 µs | RTT p99 µs | Max poll gap µs | "
          "Worst GET second µs | Seconds passing |")
    print("|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        g,w = r["GET"],r["windows"]
        passed = sum(v["late"] <= v["gets"]//100 for v in w)
        print(f"| {r['cleaner_trial']} | {max(v['backlog'] for v in w):,} | "
              f"{g['dispatch_p99_ns']/1e3:,.1f} | {g['rtt_p99_ns']/1e3:,.1f} | "
              f"{r['clock']['times']['max_gap'][3]/1e3:,.1f} | "
              f"{max(v['p99_ns'] for v in w)/1e3:,.1f} | {passed} |")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--collect",type=Path)
    fixture = cli.add_mutually_exclusive_group()
    fixture.add_argument("--local",action="store_true")
    fixture.add_argument("--cleaners",action="store_true")
    cli.add_argument("--results",type=Path)
    cli.add_argument("--controls",type=Path)
    args = cli.parse_args()
    local = args.local or args.cleaners
    if args.collect:
        row = collect(args.collect,local)
        check(("cleaner_trial" in row) == args.cleaners,"wrong local fixture")
        print(json.dumps(row,separators=(",",":"),sort_keys=True))
    else:
        source = args.results or (CLEANERS if args.cleaners else LOCAL if args.local else ARCHIVE)
        rows = list(map(json.loads,source.read_text().splitlines()))
        verify(rows,local,args.cleaners)
        reports = (cleaner_table,) if args.cleaners else (calibration,) if args.local else TABLES
        for report in reports:
            report(rows)
            print()
        if args.controls:
            check(not local,"controls require an SSD run")
            controls = list(map(json.loads,args.controls.read_text().splitlines()))
            probes.verify_controls(rows,controls)
            pipe_controls.table(controls)


if __name__ == "__main__":
    main()
