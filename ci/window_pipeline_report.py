# SPDX-License-Identifier: BUSL-1.1
"""Audit bounded pipelines on the same mixed-width stream as serial dispatch."""
import argparse
import hashlib
import json
from pathlib import Path

from continuous_report import Plan, ROOT, audit, check, measure, table, validate_schedule, windows
from shared_page_report import account, wait_bounds
from sparse_epochs import pending_outcome
from window_prefix_trial import DEPTH, KEYS, LANES, schedule

ARCHIVE = ROOT/"docs/results/window-pipeline"
ORDER = ("serial","one","four","sixteen","sixteen2","four2","one2","serial2","cut")
DEPTHS = dict(serial=0,one=1,four=4,sixteen=16,cut=16)


def validate(name,row,shape,prep,v):
    cut = name=="cut"
    p = Plan(1048576,4 if cut else 3,20)
    check(name in ORDER and row["policy"]=="separate" and
          v.get("pipeline_depth",0)==DEPTHS[name.rstrip("2")],"wrong client window or cleanup policy")
    validate_schedule(row,shape,prep,v,p,63 if cut else 0)
    if cut:
        check(not {"publication","settlement"}.intersection(row) and
              row["startup"]==dict(keys=0,join_reclaim_set=0,pack_reclaim_set=0,
                                   pack_reclaim_records=1,pack_appends=1,ring_start_pct=90),
              "wrong interrupted writer")
        check(v["unresolved"]>p.clients and v["pending_sets"]>0 and "pipeline" not in v,
              "did not interrupt overlapping commands")
        return None
    if "pipeline_depth" in v:
        check(v["pipeline"]["peak"]==v["pipeline_depth"],"did not fill the window")
    return account(row,shape,p,v)


def prefix_cases(cases,binary):
    check(len(cases)==2 and cases[0]["binaries"]==cases[1]["binaries"],"missing runtime case")
    # One shard uses the first namespace. The other three images on the
    # common test target must still be blank after the restart.
    blank = hashlib.sha256(bytes(2048*4096)).hexdigest()
    expected = {}
    writes = schedule()
    for lane,commands in enumerate(writes):
        for k,v in commands[:DEPTH-lane]:
            expected[k] = v
    versions = {k:expected.get(k,0) for k in range(KEYS)}
    recovery = dict(checked=KEYS,pending_previous=KEYS-len(expected),pending_attempted=len(expected),
                    **pending_outcome(writes,versions))
    rows = []
    for seastar,row in zip((False,True),cases,strict=True):
        builds = row["binaries"]
        check(row["writer_seastar"] is seastar and row["reader_seastar"] is (not seastar)
              and builds["towerd"]==binary and len(bytes.fromhex(builds["towerd_seastar"]))==32 and
              row["images"][1:]==[blank]*3 and row["images"][0]!=blank and
              all(len(bytes.fromhex(h))==32 for h in row["images"]) and row["cold_writes"]==[0]*4 and
              row["delivered"]==sum(range(LANES))==recovery["pending_published"] and
              row["verification"]==recovery,"inconsistent recovered prefix")
        rows.append(["Seastar" if seastar else "Native","Native" if seastar else "Seastar",
                     LANES,LANES*DEPTH,row["delivered"],len(expected),KEYS,sum(row["cold_writes"])])
    return rows


def concentration(data,field):
    """Best possible margin after dropping any three whole seconds.

    The target is equivalent to sum(100*late - gets) <= 0, so the
    largest terms always buy the most relief for a given number removed.
    """
    costs = sorted((100*w[field]-w["gets"] for w in data),reverse=True)
    check(len(costs)>3,"need at least four seconds")
    remaining = sum(costs)
    after_three = (sum(costs[3:])+99)//100
    for removed,cost in enumerate(costs):
        if remaining<=0:
            return after_three,removed
        remaining -= cost
    return after_three,None  # No nonempty subset passes.


def report(counter,folder=ARCHIVE):
    shape = measure(counter,0,1048576,4,2)
    evidence,timing,delays,traffic,recovery,spikes = {},[],[],[],[],[]
    controls = None
    for name in ORDER:
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        prep = []
        v = audit(path/"epochs",report=prep.append)
        ledger = validate(name,row,shape,prep,v)
        common = row["binaries"],[(r["changed"],r["queries"],r["hits"]) for r in prep[:3]]
        if controls is None:
            controls = common
        check(common==controls,"different executables or initial draws")
        evidence[name] = row,shape,prep,v
        cold = row["verification"]
        recovery.append([name,v["replies"],v["acknowledged_sets"],v["unresolved"],v["pending_sets"],
                         cold["pending_previous"],cold["pending_attempted"],cold["checked"],
                         sum(row["read"]["bytes_written"])])
        if ledger is None:
            continue
        traffic.append([name,*ledger[2:]])
        data = list(windows(path))
        d,t = v["deadlines"],v["timing"]
        check(len(data)==60 and v["peak_backlog"]==max(w["backlog"] for w in data)
              and sum(w["late"] for w in data)==d["late"],"incomplete windows")
        pipe = v.get("pipeline",dict(peak=1,overlapped=0))
        timing.append([name,pipe["peak"],pipe["overlapped"],f'{v["p99_ns"]/1e6:.3f}',
                       f'{t["dispatch_p99_ns"]/1e6:.3f}',f'{t["rtt_p99_ns"]/1e3:.1f}',
                       d["late"],d["missed_seconds"],v["peak_backlog"]])
        residual = v["no_prior_wait"]["late_gets"]
        own,_,mostly,_,_,long = wait_bounds(v,data)
        delays.append([name,t["after_get"]+t["after_set"],d["late"]-own,own,
                       residual["both"]+residual["rtt_only"],mostly,long])
        spikes.append([name,*concentration(data,"late"),*concentration(data,"own_late")])
    cases = [json.loads(line) for line in (folder/"prefixes.jsonl").read_text().splitlines()]
    cross = prefix_cases(cases,controls[0]["towerd"])
    table(["Run","Peak","Overlapped","GET p99 ms","Send p99 ms","Reply p99 µs","Late GETs","Missed s",
           "Peak backlog"],timing)
    table(["Run","Waited","Late only with wait","Still late","Late reply","≥80% waiting","Wait ≥47.186 ms"],delays)
    table(["Run","Excess after 3 s removed","Minimum s removed","Excess without slot wait","Minimum s without wait"],
          spikes)
    table(["Run","SET pages","SET commits","Relocated","Cleanups","Bytes","B/value B"],traffic)
    table(["Run","Replies","SETs","Unresolved","Pending SETs","Old IDs","New IDs","Checked","Reopen writes B"],
          recovery)
    table(["Writer","Reader","Sockets","Candidates","Delivered","Changed IDs","Checked","Reopen writes B"],cross)
    return evidence


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
