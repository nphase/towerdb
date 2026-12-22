# SPDX-License-Identifier: BUSL-1.1
"""Match one recorded polling gap per request to admission, publication and reply readiness."""
import argparse
from array import array
from bisect import bisect_right
from hashlib import sha256
import json
from pathlib import Path

from cycle_report import wire_order
from dispatch_report import TARGET, percentile
from durable_report import check
from exchange_bounds import Bound, load
from lane_replay import Lane, METRICS, verify_metrics
from maintenance_report import verify as verify_maintenance
from owner_watch import EVENT, PUBLICATION_HEADER, PUBLICATION_LIMIT, PUBLICATION_STRIDE, snapshot
from pcie_trace import REQUEST
from publication_report import collect as recording, verify as verify_publications
from request_gaps import ROW, TIGHT, read_recording, verify as verify_gaps
from slow_chain import FLOOR, PERIOD
from queue_origins import is_write
from wire_hosts import same_pair

ARMS = (1, 2, 5, 6)
CASES = ("observed", "post_ready", "full_gap", "frequent", "callbacks", "both", "head_only",
         "inbox", "combined", "first_combined")
STAGES = ("data", "first_flush", "descriptor", "final_flush")


def slow_writes(events):
    """Keep the original submission time even when owner wait starts later."""
    stage = 0
    for code, a, b, _, stop, gap in events:
        if code == ord("B"):
            check(stage == 0, "data after flush")
            kind = 0
        else:
            check(code == b"FDF"[stage], "out of order publication")
            kind = stage+1
            stage = kind%3
        if b-a > TARGET:
            yield a, b, kind, stop, gap


def read_writes(path, source):
    digest = sha256()
    commands = []
    with path.open("rb") as f:
        for i in range(4):
            chunk = f.read(PUBLICATION_STRIDE)
            check(len(chunk) == PUBLICATION_STRIDE, "missing owner")
            digest.update(chunk)
            n, dropped = PUBLICATION_HEADER.unpack_from(chunk)
            counts = source["owners"][i]
            check(not dropped and 0 < n <= PUBLICATION_LIMIT and n == sum(counts[k] for k in "BDF"),
                  "incomplete publication recording")
            start = PUBLICATION_HEADER.size
            entries = list(slow_writes(EVENT.iter_unpack(memoryview(chunk)[start:start+n*EVENT.size])))
            commands.append((entries, [v[1] for v in entries]))
        check(not f.read(1) and digest.hexdigest() == source["sha256"], "changed publication recording")
    return commands


class Clocks:
    """Client nanosecond bounds for each server event. Never use wall time."""
    def __init__(self, samples, rate):
        starts, ends, admits, ready, _ = samples
        self.rate = rate
        if rate:
            low = Bound(admits, starts, rate, 1)
            high = Bound(ready, ends, rate, -1)
            self.earliest = lambda t: t + low.at(t)//100
            self.latest = lambda t: t - high.at(t)//100
            check(all(low.at(t) <= (end-t)*100 for t,end in zip(ready,ends,strict=True)),
                  "incompatible clock constraints")
        else:
            lo = max(a-x for a,x in zip(starts,admits,strict=True))
            hi = min(b-y for b,y in zip(ends,ready,strict=True))
            check(lo <= hi, "no common client schedule origin")
            self.earliest = lambda t: t+lo
            self.latest = lambda t: t+hi

    def inside(self, start, end, a, b):
        # Intersection guaranteed for every offset consistent with the data.
        return max(0, min(end,self.earliest(b))-max(start,self.latest(a)))


def affected(x, commands):
    """Excess inside owner wait, plus a SET's own publication. Exclude concurrent GET I/O."""
    enter, issue, submitted, ready = x[16] or x[5], x[6], x[7], x[11]
    entries, ends = commands[x[4]]
    limit = ready if x[2] == 2 else issue
    i = bisect_right(ends,enter)
    while i < len(entries) and entries[i][0]+TARGET < limit:
        a,b,kind,stop,gap = entries[i]
        start, end = max(enter,a+TARGET), min(issue,b)
        if start < end:
            yield start,end,kind,stop,gap,False
        if x[2] == 2:
            start,end = max(submitted,a+TARGET), min(ready,b)
            if start < end:
                yield start,end,kind,stop,gap,True
        i += 1


def inbox_phases(x, phases):
    """Subset of long destination phases intersecting the posted-to-dequeued interval."""
    if not x[15]:
        return
    entries, ends = phases[x[4]]
    i = bisect_right(ends,x[15])
    while i < len(entries) and entries[i][1] < x[16]:
        kind,a,b,cpu = entries[i]
        overlap = min(x[16],b)-max(x[15],a)
        yield kind, overlap, max(0,overlap-cpu)
        i += 1


def budget(x, commands, clock, start, end, gap, stop):
    """Split the observed check gap and preserve the uncertainty at each edge."""
    admit, ready = x[5], x[11]
    left = stop-gap
    earliest, latest = clock.earliest(ready), clock.latest(ready)
    check(start <= left < stop <= end and start <= earliest <= latest <= end, "bad request clocks")
    post = max(0,stop-max(left,earliest))
    confirmed = max(0,stop-max(left,latest))
    before = max(0,min(stop,clock.earliest(admit))-left)
    work = clock.inside(left,stop,admit,ready)
    stages = [0]*4
    concurrent = tight = own = 0
    for a,b,kind,_,poll,is_own in affected(x,commands):
        # Use the full excess at the lowest permitted rate. This can
        # overstate savings when other work would have blocked issuance.
        cost = (b-a)*(100-clock.rate)//100
        stages[kind] += cost
        concurrent += clock.inside(left,stop,a,b)
        tight += cost if poll < TIGHT else 0
        own += cost if is_own else 0
    check(before+work+post <= gap and concurrent <= work and sum(stages)+post <= end-start,
          "overlapping replay savings")
    return (gap,before,work,confirmed,post,concurrent,tight,own,*stages)


def handoff(x, clock, phases, gap, stop):
    if not x[15]:
        return (0,)*5
    inbox = x[16]-x[15]
    together = clock.inside(stop-gap,stop,x[15],x[16])
    long = poll = uncharged = 0
    for kind,overlap,low in inbox_phases(x, phases):
        long += overlap
        poll += overlap if kind == "P" else 0
        uncharged += low
    return inbox,together,long,poll,uncharged


FIELDS = ("gap", "before", "work", "confirmed", "post", "concurrent", "frequent", "own", *STAGES,
          "inbox", "gap_inbox", "phase", "poll", "off_cpu")


def summarize(durations, waits, cases=CASES):
    result = {}
    for mode, samples, blocked in zip(cases, durations, waits, strict=True):
        check(len(samples) == 816000, "wrong read count")
        values = sorted(samples)
        result[mode] = dict(elapsed_ns=sum(values), blocked_ns=blocked,
                            late=sum(v >= TARGET for v in values), p99_ns=percentile(values,9900),
                            p999_ns=percentile(values,9990), max_ns=values[-1])
    return result


def compare(samples, raw, gaps, commands, phases, rate, *, split=False):
    # The remote comparison retains each barrier separately. Run every
    # alternative against the same schedule to preserve queue propagation.
    cases = CASES + STAGES if split else CASES
    starts, ends, _, _, _ = samples
    clock = Clocks(samples, rate)
    heads = [None]*20
    lanes = [Lane(cases) for _ in heads]
    waits = [0]*len(cases)
    reads = [array("Q") for _ in cases]
    large = [0]*len(cases)
    sums = {op:[0]*len(FIELDS) for op in ("GET","SET")}
    peak = None
    offsets = array("i",[-1])*len(starts)
    for i,x in enumerate(REQUEST.iter_unpack(raw)):
        slot = 20*x[1]+x[0]-1
        check(0 <= slot < len(starts) and offsets[slot] < 0, "invalid owner slot")
        offsets[slot] = i*REQUEST.size
    check(min(offsets) >= 0, "incomplete owner log")
    # Replay every connection in order. Change only the selected round trip
    # durations. Preserve the observed time to dispatch after each lane frees.
    for j,(start,end) in enumerate(zip(starts,ends,strict=True)):
        k, due = j%20, j*PERIOD
        x = REQUEST.unpack_from(raw, offsets[j])
        write = x[2] == 2
        gap,stop = ROW.unpack_from(gaps,j*ROW.size)
        parts = budget(x,commands,clock,start,end,gap,stop)
        transfer = handoff(x,clock,phases,gap,stop)
        parts += transfer
        totals = sums["SET" if write else "GET"]
        for i,n in enumerate(parts):
            totals[i] += n
        first = j < 20 or ends[j-20] <= due
        post, frequent = parts[4], parts[6]
        callback = sum(parts[8:12])
        both = post+callback
        inbox = transfer[0]*(100-rate)//100
        combined = both + inbox
        changes = (0,post,gap,frequent,callback,both,both if first else 0,
                   inbox,combined,combined if first else 0)
        if split:
            changes += parts[8:12]
        times = lanes[k].advance_by(due,start,end,changes)
        if first:
            heads[k] = (j,start,end,stop,parts,x)
        if write:
            continue
        for i,(elapsed,wait) in enumerate(times):
            reads[i].append(elapsed)
            waits[i] += wait
            large[i] += elapsed >= FLOOR
        if times[0][1] and (peak is None or times[0][1] > peak["wait"]):
            h, a, b, stop, detail, record = heads[k]
            peak = dict(slot=j,wait=times[0][1],head=h,start=a,end=b,gap_end=stop,
                        parts=dict(zip(FIELDS,detail)),replayed=[p[1] for p in times],
                        request=list(record),phases=list(inbox_phases(record,phases)))
    return dict(scenarios=summarize(reads,waits,cases), large=dict(zip(cases,large,strict=True)),
                totals={op:dict(zip(FIELDS,v)) for op,v in sums.items()}, peak=peak)


def earlier(peak, other_start, other_admit, rate):
    """A peer cannot arrive before its client dispatch, even if the clocks drift."""
    delta = peak["request"][5]-other_admit
    return max(0,other_start-peak["start"]+delta-rate_ceil(abs(delta),rate))


def rate_ceil(duration, rate):
    return (duration*rate+99)//100


def neighbors(peak, samples, routes, rate):
    """Keep a witness for the lower bound and full peer exchanges inside it."""
    starts, ends, admits, _, sends = samples
    h = peak["head"]
    nearby = range(max(0,h-1000),min(len(starts),h+1001))
    delay, peer = max((earlier(peak,starts[k],admits[k],rate),k) for k in nearby if k != h)
    a, x = peak["start"], peak["request"][5]
    left = x-delay*100//(100+rate)
    return dict(witness=[peer,starts[peer],admits[peer]], delay=delay,
                client=[[k,starts[k],ends[k]] for k in nearby if k%2 == h%2
                        and a < starts[k] < ends[k] < a+delay],
                server=[[k,admits[k],sends[k]] for k in nearby if routes[k%20] == routes[h%20]
                        and left < admits[k] <= sends[k] < x],
                routes=routes)


def verify_neighbors(peak, rate):
    evidence = peak["neighbors"]
    h, a, b, req = peak["head"], peak["start"], peak["end"], peak["request"]
    peer, start, admit = evidence["witness"]
    delay = evidence["delay"]
    routes = evidence["routes"]
    check(len(routes) == 20 and all(type(x) is int and 0 <= x < 4 for x in routes)
          and routes[h%20] == req[3], "inconsistent socket owners")
    check(0 <= peer < 960000 and 0 < abs(peer-h) <= 1000 and peer*PERIOD <= start and admit > 0
          and delay == earlier(peak,start,admit,rate)
          and delay+(req[11]-req[5])*(100-rate)//100 <= b-a, "invalid pre-admission bound")
    for side in ("client","server"):
        previous = -1
        for k,first,last in evidence[side]:
            check(previous < k < 960000 and 0 < abs(k-h) <= 1000 and k%20 != h%20,
                  "duplicate or invalid peer")
            previous = k
            if side == "client":
                check(k%2 == h%2 and k*PERIOD <= first and a < first < last < a+delay,
                      "exchange outside client interval")
            else:
                check(routes[k%20] == req[3] and req[5]-delay*100//(100+rate) < first <= last < req[5],
                      "exchange outside server interval")


def source(path, gap_path, item, *, rate):
    """Same input validation for a local control and a guarded two-host restart."""
    row = item["row"]
    root = path/row["case"]
    client = (root/"client").read_bytes()
    check(json.loads((root/"verified").read_text()) == row and
          sha256((root/"observers.bin").read_bytes()).hexdigest() == item["observer_sha256"],
          "changed server evidence")
    gaps = read_recording(gap_path,client)
    counts = verify_gaps(client,gaps)
    check(counts["GET"] == 816000 and counts["SET"] == 144000, "incomplete client")
    commands = read_writes(root/"publications.bin",item["publications"])
    samples,_,_,routes = load(path,item)
    raw = (root/"requests.bin").read_bytes()
    check(sha256(raw).hexdigest() == item["trace"]["trace_sha256"], "changed server trace")
    first = min(samples[2])
    with (root/"observers.bin").open("rb") as f:
        owners = snapshot(f.fileno(),4,first,max(samples[4])-first,timing=True)
    phases = []
    for owner in owners:
        entries = [[k,a+first,b+first,c] for k,a,b,c in owner["phases"]]
        phases.append((entries,[v[2] for v in entries]))
    result = compare(samples,raw,gaps,commands,phases,rate,split=bool(row["info"]["scratch_pcie"]))
    if row["info"]["scratch_pcie"] and result["peak"]:
        result["peak"]["neighbors"] = neighbors(result["peak"],samples,routes,rate)
    result.update({k:item["trace"][k] for k in ("case","trace_sha256","client_sha256")})
    result.update(rate=rate, gaps_sha256=sha256(gaps).hexdigest())
    return result


def check_totals(parts, rate, rtt):
    check(set(parts) == set(FIELDS) and all(type(v) is int and v >= 0 for v in parts.values()),
          "invalid timing counters")
    p = parts
    writes = sum(p[k] for k in STAGES)
    check(p["before"]+p["work"]+p["post"] <= p["gap"] <= rtt
          and p["confirmed"] <= p["post"] and p["concurrent"]+p["gap_inbox"] <= p["work"]
          and max(p["frequent"],p["own"]) <= writes
          and max(p["poll"],p["off_cpu"]) <= p["phase"] <= p["inbox"]
          and writes+p["post"] <= rtt, "invalid overlap or client gap")
    if rate == 0:
        check(p["gap_inbox"] <= p["inbox"] and p["concurrent"] <= writes
              and p["inbox"]+writes+p["post"] <= rtt, "impossible same-kernel overlaps")


def verify(result, item, rate):
    from pcie_trace import durations
    check(result["rate"] == rate and len(bytes.fromhex(result["gaps_sha256"])) == 32, "bad gap source")
    split = bool(item["row"]["info"]["scratch_pcie"])
    cases = CASES + STAGES if split else CASES
    verify_metrics(result,item,cases,())
    s, large = result["scenarios"], result["large"]
    check(set(large) == set(cases), "missing floor counts")
    for mode in cases:
        check(type(large[mode]) is int and 0 <= large[mode] <= s[mode]["late"]
              and bool(large[mode]) == (s[mode]["max_ns"] >= FLOOR), "wrong long GET count")
    for a,b in (("post_ready","full_gap"), ("post_ready","both"), ("frequent","callbacks"),
                ("callbacks","both"), ("head_only","both"), ("head_only","first_combined"),
                ("both","combined"), ("inbox","combined"), ("first_combined","combined")):
        check(large[b] <= large[a] and all(s[b][k] <= s[a][k] for k in METRICS),
              "non-monotone replay")
    check(all(large[k] <= large["observed"] for k in cases), "new long GET")
    check(set(result["totals"]) == {"GET","SET"}, "missing timing totals")
    for op,p in result["totals"].items():
        check_totals(p,rate,item["row"][op+"_SUM"]["rtt_ns"])
    p = result["totals"]["GET"]
    check(p["own"] == 0, "GET publication")
    base = s["observed"]["elapsed_ns"]-s["observed"]["blocked_ns"]
    for k,n in (("full_gap",p["gap"]), ("post_ready",p["post"]), ("frequent",p["frequent"]),
                ("callbacks",sum(p[t] for t in STAGES)), ("both",sum(p[t] for t in STAGES)+p["post"])):
        check(base-s[k]["elapsed_ns"]+s[k]["blocked_ns"] == n, "GET service differs from savings")
    if split:
        for stage in STAGES:
            check(base-s[stage]["elapsed_ns"]+s[stage]["blocked_ns"] == p[stage]
                  and large["callbacks"] <= large[stage]
                  and all(s["callbacks"][k] <= s[stage][k] for k in METRICS),
                  "isolated stage savings do not reconcile")
            if p[stage]+result["totals"]["SET"][stage] == 0:
                check(s[stage] == s["observed"], "no-op replay changed latency")
    if rate == 0:
        check(base-s["inbox"]["elapsed_ns"]+s["inbox"]["blocked_ns"] == p["inbox"],
              "GET handoff budget")
    peak = result["peak"]
    if s["observed"]["blocked_ns"] == 0:
        check(peak is None, "handoff evidence without a queue")
        return
    check(peak is not None, "missing largest wait")
    slot, head, r = peak["slot"],peak["head"],peak["request"]
    a,b,w = peak["start"],peak["end"],peak["wait"]
    h = peak["parts"]
    check(0 <= head < slot < 960000 and head%20 == slot%20 and not is_write(slot)
          and r[:3] == [head%20+1,head//20,1+is_write(head)]
          and 0 <= r[3] < 4 and 0 <= r[4] < 4 and sum(durations(r)) <= b-a
          and head*PERIOD <= a <= peak["gap_end"]-h["gap"] < peak["gap_end"] <= b
          and 0 < w <= s["observed"]["max_ns"] and b <= w+slot*PERIOD,
          "invalid head of largest queue")
    check_totals(h,rate,b-a)
    if split:
        verify_neighbors(peak,rate)
    check(h["inbox"] == r[16]-r[15] and all(k in ("A","I","S","P") and 0 <= low <= n
          for k,n,low in peak["phases"]) and h["phase"] == sum(n for _,n,_ in peak["phases"])
          and h["off_cpu"] == sum(low for _,_,low in peak["phases"])
          and h["poll"] == sum(n for k,n,_ in peak["phases"] if k == "P"), "inbox phase totals")
    check(len(peak["replayed"]) == len(cases) and peak["replayed"][0] == w
          and all(0 <= v <= min(w,s[k]["max_ns"]) for k,v in zip(cases,peak["replayed"],strict=True)),
          "invalid replay of largest wait")


def portable(control, relaxed):
    """Hiding the common clock may weaken a guarantee, never strengthen it."""
    for name in ("case","trace_sha256","client_sha256","gaps_sha256"):
        check(control[name] == relaxed[name], "different clock control")
    for op,p in control["totals"].items():
        r = relaxed["totals"][op]
        check(r["gap"] == p["gap"] and r["post"] >= p["post"] and all(
            r[k] <= v for k,v in p.items() if k != "post"), "infeasible relaxed overlap")
    a,b = control["scenarios"], relaxed["scenarios"]
    for k in ("observed","full_gap"):
        check(a[k] == b[k], "client clock changed")
    for k in METRICS:
        check(a["post_ready"][k] >= b["post_ready"][k] and all(
              a[mode][k] <= b[mode][k] for mode in ("frequent","callbacks","inbox")), "clock bounds reversed")


def paired(rows):
    check(len(rows) == 4, "expected four traced rotation trials")
    local = rows[0]["row"].get("fixture") == "file-nvme-tcp"
    same_pair([item["row"] for item in rows],required=not local)
    for arm,item in zip(ARMS,rows,strict=True):
        r = item["row"]
        check(r.get("rotation_trial") == arm and r["publication_trace"] == 1
              and r["info"]["scratch_pcie"] == int(not local)
              and (("kernels" not in r and r.get("fixture") == "file-nvme-tcp") if local
                   else ("fixture" not in r and r["case"] == wire_order("pcie-rotation")[arm-1])),
              "wrong host or layout")
        verify_maintenance(item)
        verify_publications(item)
        verify(item["joined"],item,0 if local else 5)
        check(("relaxed" in item) == local, "unexpected clock comparison")
        if local:
            verify(item["relaxed"],item,5)
            portable(item["joined"],item["relaxed"])
    check(len({i["row"]["digest"] for i in rows}) == 1
          and len({i["row"]["info"]["scratch_device_pages"] for i in rows}) == 1
          and all(len({i["joined"][k] for i in rows}) == 4
                  for k in ("trace_sha256","client_sha256","gaps_sha256"))
          and len({i["publications"]["sha256"] for i in rows}) == 4, "repeated or unmatched trial")


def collect(path, client=None):
    rows = []
    for arm in ARMS:
        if client is None:
            folder = path/f"arm{arm}"
            item = recording(folder)
            gaps = folder/item["row"]["case"]/"gaps.bin"
            item["joined"] = source(folder,gaps,item,rate=0)
            item["relaxed"] = source(folder,gaps,item,rate=5)
        else:
            folder = path
            case = wire_order("pcie-rotation")[arm-1]
            item = recording(folder,case)
            item["joined"] = source(folder,client/(case+".bin"),item,rate=5)
        rows.append(item)
    paired(rows)
    return rows


def schedule(rows, trials):
    """Reconcile all traced rows with the ordinary eight-run wire report."""
    from wire_report import verify as verify_wire
    paired(rows)
    same_pair(trials,required=True)
    check([t["case"] for t in trials] == wire_order("pcie-rotation") and
          [trials[i-1] for i in ARMS] == [r["row"] for r in rows] and
          len({t["digest"] for t in trials}) == 1, "unmatched traced and control runs")
    yield "| Trial | Pages | Recorded | GET p99 µs | RTT p99 µs | Worst second p99 µs | GETs ≥250 µs |"
    yield "|"+"---:|"*7
    for i,t in enumerate(trials,1):
        verify_wire(t)
        check(t["checked"] == 58000 and t["LOAD"]["completed"] == 960000
              and t["SET"]["samples"] == 144000 and t["CAPACITY"]["refused"] == 0
              and t.get("publication_trace",0) == int(i in ARMS), "wrong SSD schedule or coverage")
        g = t["GET"]
        late = sum(w["late"] for w in t["windows"])
        worst = max(w["p99_ns"] for w in t["windows"])
        yield (f'| {i} | {t["info"]["scratch_descriptor_pages"]} | {"yes" if i in ARMS else "no"} | '
               f'{g["p99_ns"]/1000:,.1f} | {g["rtt_p99_ns"]/1000:,.1f} | {worst/1000:,.1f} | {late:,} |')


def stages(rows):
    paired(rows)
    yield "| Trial | Observed | Data | First flush | Descriptor | Final flush | All four | Frequent | After ready |"
    yield "|"+"---:|"*9
    for arm,item in zip(ARMS,rows,strict=True):
        check(item["row"]["info"]["scratch_pcie"] == 1,"stage breakdown requires the PCIe comparison")
        values = item["joined"]["scenarios"]
        modes = ("observed", *STAGES, "callbacks", "frequent", "post_ready")
        yield f"| {arm} | " + " | ".join(f'{values[k]["p99_ns"]/1000:,.1f}' for k in modes) + " |"


def origins(rows):
    yield "| Trial | First slot | Command | Waiting GET | Wait | Round trip | Before admission ≥ | Client peers | Server peers |"
    yield "|"+"---:|"*9
    for arm,item in zip(ARMS,rows,strict=True):
        p = item["joined"]["peak"]
        if p is None:
            yield f"| {arm} | — | — | — | 0 | — | — | — | — |"
            continue
        info = p["neighbors"]
        op = "SET" if is_write(p["head"]) else "GET"
        yield (f'| {arm} | {p["head"]:,} | {op} | {p["slot"]:,} | {p["wait"]/1000:,.1f} | '
               f'{(p["end"]-p["start"])/1000:,.1f} | {info["delay"]/1000:,.1f} | '
               f'{len(info["client"])} | {len(info["server"])} |')


def table(rows):
    paired(rows)
    modes = ("observed","post_ready","frequent","callbacks","inbox","first_combined","combined")
    for field in ("p99_ns","large"):
        yield "| Trial | Pages | Observed | After ready | Frequent | Writes and flushes | Inbox | First only | Combined |"
        yield "|"+"---:|"*9
        for arm,item in zip(ARMS,rows,strict=True):
            r = item["joined"]
            cols = ([f"{r['scenarios'][k][field]/1e6:.3f}" for k in modes] if field != "large" else
                    [f"{r['large'][k]:,}" for k in modes])
            yield f"| {arm} | {item['row']['info']['scratch_descriptor_pages']} | " + " | ".join(cols) + " |"
        yield ""
    yield "| Trial | First slot | Command | GET slot | Wait ms | Inbox ms | Poll ms | CPU shortfall ms | Client gap ms | Gap in inbox ms |"
    yield "|"+"---:|"*10
    for arm,item in zip(ARMS,rows,strict=True):
        peak = item["joined"]["peak"]
        if peak is None:
            yield f"| {arm} | — | — | — | 0.000 | — | — | — | — | — |"
            continue
        p = peak["parts"]
        values = [peak["wait"],p["inbox"],p["poll"],p["off_cpu"],p["gap"],p["gap_inbox"]]
        op = "SET" if is_write(peak["head"]) else "GET"
        yield (f"| {arm} | {peak['head']:,} | {op} | {peak['slot']:,} | "
               + " | ".join(f"{n/1e6:.3f}" for n in values)+" |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--local",type=Path,help="control directory with arm1, arm2, arm5, arm6")
    mode.add_argument("--pcie",type=Path,nargs=2,metavar=("SERVER","CLIENT_GAPS"))
    mode.add_argument("--results",type=Path)
    cli.add_argument("--schedule",type=Path,help="verify and show the eight companion PCIe runs with --results")
    args = cli.parse_args()
    if args.schedule and not args.results:
        cli.error("--schedule requires --results")
    if args.results:
        rows = list(map(json.loads,args.results.read_text().splitlines()))
        if args.schedule:
            trials = list(map(json.loads,args.schedule.read_text().splitlines()))
            print("\n".join(schedule(rows,trials))+"\n")
            print("\n".join(stages(rows))+"\n")
            print("\n".join(origins(rows))+"\n")
        print("\n".join(table(rows)))
    else:
        for record in collect(*(args.pcie or [args.local])):
            print(json.dumps(record,separators=(",",":")))
