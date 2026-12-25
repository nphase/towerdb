# SPDX-License-Identifier: BUSL-1.1
"""Check two log sizes on the same traffic and clock builds, including cold recovery."""
import argparse
from bisect import bisect_left
import gzip
import json
from pathlib import Path

from compact_report import check, table
from desktop_path import ROOT
from packed_capacity import PAGE, plan, schedule
from packed_footprint import ARCHIVE as FOOTPRINT, required, validate as validate_shape
from record_packing import audit
from reply_floor import replay, schedule as read_prefix
from spare_clock import BUDGET, SECOND, read
from capacity_plan import LIMIT, tag_bits, trigger
from pulse_report import THRESHOLD
from stream_check import fields

ARCHIVE = ROOT/"docs/results/spare-space"
PILOTS = ("narrow-pilot","wide-pilot")
FULL = ("narrow","wide","wide-repeat","narrow-repeat")


def intervals(owners,end):
    # Limit duration to the schedule. A gap crossing an endpoint must
    # still cover the entire budget inside the run to count.
    return [(max(0,a),min(end,b),r>old) for owner in owners for a,b,_,r,_,old in owner
            if min(end,b)-max(0,a)>=BUDGET]


def union(ranges):
    out = []
    for a,b in sorted(ranges):
        if not out or a>out[-1][1]:
            out.append((a,b))
        else:
            out[-1] = out[-1][0],max(b,out[-1][1])
    return out


def covered(ranges,starts,a,b):
    """Count each instant in the intersection with the merged gaps once."""
    i = bisect_left(starts,b)-1
    ns = 0
    while i>=0 and ranges[i][1]>a:
        ns += min(b,ranges[i][1])-max(a,ranges[i][0])
        i -= 1
    return ns


def remaining(prefix,trace,gaps,end):
    """Compare dropping a whole affected reply with removing just the overlap."""
    owners = union((a,b) for a,b,_ in gaps)
    all_gaps = union(owners+[tuple(gap) for worker in trace["workers"] for gap in worker["gaps"]])
    server = [a for a,_ in owners]
    either = [a for a,_ in all_gaps]
    slow,other,clear,reduced,residual = [],[],[],[],[]
    total = server_ns = either_ns = 0
    for i,_,sent,finish,*_ in trace["exchanges"]:
        if finish-sent<THRESHOLD or sent<0 or finish>end:
            continue
        item = i,finish-sent
        slow.append(item)
        cost = finish-sent
        own = covered(owners,server,sent,finish)
        both = covered(all_gaps,either,sent,finish)
        check(0<=own<=both<=cost,"invalid gap overlap")
        total += cost
        server_ns += own
        either_ns += both
        if not own:
            other.append(item)
        if not both:
            clear.append(item)
        if cost>own:
            reduced.append((i,cost-own))
        if cost>both:
            residual.append((i,cost-both))
    totals = [replay(prefix,events) for events in (slow,other,clear)]
    check(all(x>=y>=z for x,y,z in zip(*totals,strict=True)),"filtering a reply increased delays")
    cut = replay(prefix,reduced,minimum=1)
    rest = replay(prefix,residual,minimum=1)
    for full,owner,both,dropped,clear_only in zip(totals[0],cut,rest,*totals[1:],strict=True):
        check(full>=owner>=both>=clear_only and owner>=dropped,"inconsistent overlap replay")
    drop = [len(slow),len(other),len(clear),*(pair[0] for pair in totals),totals[-1][1]]
    return drop,[total,server_ns,either_ns-server_ns,cut[0],rest[0],rest[1]]


def phase(trace,gaps,windows):
    """Use only fully observed one-second bands from the earlier wall-clock test."""
    from pulse_report import intersect
    from versioned_pulse import predictions
    stop = len(windows)*SECOND
    bands = predictions(trace["phase_ns"],stop)
    check(bands,"no complete prediction bands")
    observer = intersect([(0,stop)],trace["observer"]["gaps"])
    common = observer
    for worker in trace["workers"]:
        common = intersect(common,worker["gaps"])
    long_owner = union((a,b) for a,b,_ in gaps if b-a>=THRESHOLD)
    shared = intersect(common,long_owner)
    inside = [sum(max(0,min(b,d)-max(a,c)) for a,b in shared) for c,d in bands]
    outside = sum(b-a for a,b in shared)-sum(inside)
    # Drop each entire arrival second that touched a prediction, even
    # when most of it was outside. Count misses in the remaining seconds.
    near = {t for a,b in bands for t in range(a//SECOND,(b-1)//SECOND+1)}
    rest = [w for t,w in enumerate(windows) if t not in near]
    return [len(bands),sum(v>0 for v in inside),f"{sum(inside)/1e6:.3f}",f"{outside/1e6:.3f}",
            len(rest),sum(w["gets"] for w in rest),sum(w["late"] for w in rest),
            sum(w["own_late"] for w in rest)]


def samples(path):
    with gzip.open(path,"rt",encoding="ascii") as src:
        config = fields(next(src).split())
        check(next(src).startswith("PRELOAD "),"missing preload")
        windows = [fields(next(src).split()[1:]) for _ in range(config["seconds"])]
        trace = json.loads(next(line[6:] for line in src if line.startswith("WATCH ")))
    return windows,trace


def provision(peak,loaded,span):
    """Smallest data region that keeps the maximum initial fill at or below loaded/span."""
    check(0<loaded<span and peak>0,"invalid occupancy")
    pages = (peak*span+loaded-1)//loaded
    check(pages+2>=required(peak,95),"insufficient cleaning or batch reserve")
    return pages


def sizing(runs):
    shape = json.loads(FOOTPRINT.read_text())
    validate_shape(shape)
    owners = shape["owners"]
    check((shape["first"],shape["count"],len(owners))==(0,LIMIT,64),"incomplete sizing history")
    peak = max(o["packed"]["pages"] for o in owners)
    rows = []
    for layout in ("narrow","wide"):
        row,expected,_,_,_ = runs[layout]
        loaded = max(o[2] for o in expected)
        span = row["pages"]-514
        pages = provision(peak,loaded,span)
        total = (pages+514)*PAGE*len(owners)
        rows.append([layout,f"{100*loaded/span:.3f}%",pages,trigger(pages+2,95)-peak,
                     tag_bits(pages+2,word=True),f"{total/1e12:.3f}"])
    table(["Layout","Peak fill","Data span per owner","Min slack pages","Tag bits","Total TB"],rows)


def report(counter,folder=ARCHIVE,*,pilots_only=False):
    plans,history,runs = {},{},{}
    traffic,clocks,latencies,phases,delays,clipped,pulses,recovery = [],[],[],[],[],[],[],[]
    builds = prefix = None
    earliest = 0
    for name in PILOTS if pilots_only else PILOTS+FULL:
        layout = name.split("-")[0]
        pilot = name in PILOTS
        if pilot not in plans:
            plans[pilot] = plan(counter,pilot,pack_appends=True,population=None if pilot else "spare")
        expected = plans[pilot]
        row = json.loads((folder/(name+".json")).read_text())
        path = folder/(name+".txt.gz")
        log = schedule(path)
        m = audit(row,expected,log,"records-pilot" if pilot else "records",spare=layout)
        if builds is None:
            builds = row["binaries"]
        v = row["verified"]
        common = (v["digest"],v["history"],v["widths"]["8192"]["sets"],m["values"],row["append"]["preload"])
        check(row["spare"]["layout"]==layout and builds==row["binaries"]
              and history.setdefault(pilot,common)==common,"different builds, layout or versions")
        owners = read(folder/(name+".gaps.gz"),row)
        # The launcher uses this VM's monotonic clock for all six
        # invocations. Even ignoring target startup, scans cannot overlap.
        check(row["spare"]["begin"]>=earliest,"wrong order or overlapping trials")
        earliest = (row["spare"]["end"]+row["settlement"]["elapsed_ns"]
                    +row["ready_ns"]+row["verify_ns"])
        end = row["seconds"]*SECOND
        gaps = intervals(owners,end)
        span = row["pages"]-514
        slack = trigger(row["pages"]-512,95)-max(o[2] for o in expected)
        span_count = min(o["ring_retired_pages"] for o in row["loaded"])/span
        net = m["retired"]-m["moved"]
        check(pilot or span_count>=2,"missing multiple complete passes on every owner")
        traffic.append([name,slack,f"{span_count:.2f}",m["moved"],net,f'{m["moved"]/net:.2f}',
                        m["written"]*PAGE,f'{m["written"]*PAGE/m["values"]:.2f}×'])
        clocks.append([name,len(gaps),sum(retire for _,_,retire in gaps),
                       sum(b-a>=THRESHOLD for a,b,_ in gaps),
                       f'{max((b-a for a,b,_ in gaps),default=0)/1e6:.3f}',
                       f'{sum(b-a for a,b,_ in gaps)/1e6:.3f}',
                       f'{sum(b-a for a,b in union((a,b) for a,b,_ in gaps))/1e6:.3f}'])
        d = v["deadlines"]
        latencies.append([name,d["late"],v["no_prior_wait"]["late_lower"],d["missed_seconds"],
                          f'{v["get_p99_ns"]/1e6:.3f}',f'{v["timing"]["rtt_p99_ns"]/1e6:.3f}',
                          f'{v["get_p999_ns"]/1e6:.3f}',f'{d["set_p99_ns"]/1e6:.3f}'])
        q = row["settlement"]
        later = sum(b["pages_written"]-a["pages_written"] for a,b in zip(q["stop"],q["quiet"],strict=True))
        recovery.append([name,d["gets"],v["commands"]-d["gets"],later,m["data"],
                         f'{row["ready_ns"]/1e9:.3f}',f'{row["verify_ns"]/1e9:.2f}',v["checked"]])
        if not pilot:
            if prefix is None:
                prefix = read_prefix(rounds=row["seconds"]*1000)
            check(sum(lane[-1] for lane in prefix)==d["gets"],"different serial schedule")
            windows,trace = samples(path)
            pulses.append([name,*phase(trace,gaps,windows)])
            for start,finish in ((0,15),(15,90),(90,150)):
                band = windows[start:finish]
                # Use the last *completed* sample before the cut. A lower
                # bound on each owner's cumulative pages, including repeats.
                floor = min(max(r for _,b,_,r,_,_ in owner if b<=finish*SECOND) for owner in owners)
                phases.append([name,f"{start+1}–{finish}",f"{floor/span:.2f}",
                               sum(start*SECOND<b<=finish*SECOND for _,b,_ in gaps),
                               sum(w["late"] for w in band),sum(w["gets"] for w in band),
                               max(w["backlog"] for w in band)])
            bounds,cut = remaining(prefix,trace,gaps,end)
            check(bounds[3]<=v["late_gets"],"replay exceeds measured misses")
            delays.append([name,*bounds])
            clipped.append([name,*(f"{ns/1e9:.3f}" for ns in cut[:3]),*cut[3:]])
        runs[name] = row,expected,log,m,owners
    table(["Run","Start slack","Min spans","Copies","Freed","Copies/freed","Update bytes",
           "Bytes/value byte"],traffic)
    table(["Run","Gaps ≥250 µs","With retirement","Gaps ≥5 ms","Longest ms","Owner sum ms","Union ms"],clocks)
    table(["Run","Late GETs","Late without prior wait","Missed seconds","GET p99 ms","Reply p99 ms",
           "GET p99.9 ms","SET p99 ms"],latencies)
    if phases:
        table(["Run","Seconds","Min spans by end","Gaps ending","Late","GETs","Peak end backlog"],phases)
        table(["Run","Slow replies","No owner gap","Neither gap","Late from all","Late without owner gaps",
               "Late with neither","≥47 ms with neither"],delays)
        table(["Run","Slow reply s","Owner overlap s","Additional client s","Late after owner cut",
               "Late after both cuts","≥47 ms after both cuts"],clipped)
        table(["Run","Bands","Hits","Shared ms inside","Shared ms outside","Other seconds",
               "Other GETs","Other late","Other late without prior wait"],pulses)
    table(["Run","GETs","SETs","Later pages","Replay pages","Ready s","Verify s","Verified"],recovery)
    if not pilots_only:
        sizing(runs)
    return runs


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("counter",help="path to packed_pages")
    parser.add_argument("--folder",type=Path,default=ARCHIVE)
    parser.add_argument("--pilots-only",action="store_true")
    args = parser.parse_args()
    report(args.counter,args.folder,pilots_only=args.pilots_only)
