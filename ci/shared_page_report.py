# SPDX-License-Identifier: BUSL-1.1
"""Reconcile shared pages, durable replies, controller traffic and cold recovery."""
import argparse
from functools import lru_cache
import json
from pathlib import Path

from continuous_report import Plan, ROOT, audit, check, measure, table, validate_schedule, windows
from cycle_ledger import shard
from join_report import bursts
from packed_wrap import PAGE, ROTATION, check_settlement, trigger
from pcie_tail import bin_floor
from stream_check import TARGET_NS, version_width

ARCHIVE = ROOT/"docs/results/shared-pages"
ORDER = ("separate","joined","shared","shared2","joined2","separate2","cut")
SSD_NS = 47_185_920  # Lower edge of the original remote GET p99 bucket.


@lru_cache(maxsize=2)
def routes(keys,seconds):
    # The schedule draws are independent of completion order. Rebuild
    # the per-owner totals once for the six identical complete runs.
    p = Plan(keys,3,seconds)
    suffix = bytes(range(248))
    counts = [[0,0] for _ in range(p.owners)]
    for j in range(p.epochs):
        for lane in range(p.clients):
            for _,k,read in p.lane(j,lane):
                if not read:
                    owner = shard(k.to_bytes(8,"little")+suffix,p.owners)
                    counts[owner][0] += 1
                    counts[owner][1] += version_width(k)==8192
    return counts


def account(row,shape,p,v,*,extra_extents=(0,0,0,0)):
    policy = row["policy"]
    counts = routes(p.keys,p.seconds)
    final = row["completed"][0]
    group = row["publication"]
    check_settlement(dict(keys=p.keys,loaded=final,cleaning=group,settlement=row["settlement"]),
                     [(o["keys"],) for o in shape["owners"]])
    expected = {"async_commits","joined_sets","mset_commits","mset_pages","ring_async_commits",
                "ring_packed_pages_saved","ring_repack_splits","ring_repack_shrunk_pages"}
    if policy!="separate":
        expected.update(("reclaim_sets","reclaim_set_probes"))
    if policy=="shared":
        expected.add("ring_packed_sets")
    limit = trigger(row["pages"]-ROTATION,90)
    span = row["pages"]-ROTATION-2
    incoming = commits = cleaning = moved = joined = packed = 0
    for i,(owner,(sets,large)) in enumerate(zip(shape["owners"],counts,strict=True)):
        o,g = final[i],group[i]
        check(set(g)==expected and all(type(n) is int and n>=0 for n in g.values()),
              "wrong publication fields")
        initial = owner["packed"]["pages"]
        check(g["mset_pages"]==initial<limit and g["mset_commits"]==owner["groups"],
              "wrong preload")
        ordinary = g["async_commits"]-g["mset_commits"]
        shared = g.get("reclaim_sets",0)
        same_page = g.get("ring_packed_sets",0)
        clean = g["ring_async_commits"]
        check(clean==row["settlement"]["quiet"][i]["ring_async_commits"]>0 and
              same_page<=shared<=clean and g.get("reclaim_set_probes",0)<=clean and
              g["joined_sets"]<=7*ordinary and ordinary+g["joined_sets"]+shared==sets and
              1+g["async_commits"]+clean==o["commit_generations"],"incorrect SET accounting")
        copied,retired = o["ring_relocated_pages"],o["ring_retired_pages"]
        saved,splits,shrunk = (g[k] for k in ("ring_packed_pages_saved","ring_repack_splits",
                                             "ring_repack_shrunk_pages"))
        check(clean<=retired<=12*clean and 0<=shrunk<=min(saved,splits) and
              same_page<=saved-shrunk+splits<=3*clean+same_page+extra_extents[i] and
              0<saved<=retired-copied,"invalid packing counts")
        # Two guard pages and one descriptor per generation. Neither
        # skipped padding nor releases of padding write any data.
        written = o["pages_written"]
        walked = written-2-o["commit_generations"]
        appended = walked-initial-copied
        check(ordinary+shared+2*large<=appended<=sets+2*large and
              walked==retired+o["ring_data_pages"] and 0<o["ring_data_pages"]<limit and
              walked//span<=o["ring_wraps"]<=walked//(span-2) and
              written*PAGE==row["written"]["bytes_written"][i],"unbalanced page counts")
        check(all(o[k]==row["recovered"][i][k] for k in ("commit_generations","ring_data_pages","keys")),
              "cold log changed")
        incoming += appended
        commits += ordinary
        cleaning += clean
        moved += copied
        joined += shared
        packed += same_page
    check(bool(joined)==(policy!="separate") and bool(packed)==(policy=="shared") and
          sum(n for n,_ in counts)==v["acknowledged_sets"] and
          sum(n for _,n in counts)==v["widths"]["8192"]["sets"],"wrong workload or unused option")
    values = sum(int(n)*w["sets"] for n,w in v["widths"].items())
    total = PAGE*(incoming+commits+cleaning+moved)
    return [joined,packed,incoming,commits,moved,cleaning,total,f"{total/values:.2f}×"]


def validate(name,row,shape,prep,v):
    cut = name=="cut"
    p = Plan(1048576,4 if cut else 3,20)
    policy = "shared" if cut else name.rstrip("2")
    check(name in ORDER and row["policy"]==policy,"wrong policy")
    validate_schedule(row,shape,prep,v,p,63 if cut else 0)
    if cut:
        check(not {"publication","settlement"}.intersection(row),"snapshot after interruption")
        check(row["startup"]==dict(keys=0,join_reclaim_set=1,pack_reclaim_set=1,
                                   pack_reclaim_records=1,pack_appends=1,ring_start_pct=90),
              "wrong interrupted writer")
        return None
    return account(row,shape,p,v)


def wait_bounds(v,data):
    """Use two independent lower bounds. Never add overlapping populations."""
    residual = v["no_prior_wait"]
    late = residual["late_gets"]
    count = residual["late_lower"]
    budget = late["dispatch_ns"]+late["rtt_ns"]-count*TARGET_NS
    check(count==residual["late_upper"] and budget>=0,"inconsistent remaining delay")

    def exceptions(minimum):
        # All residual misses used at least TARGET_NS, even those that
        # are not in the tail. Only the excess can pay for larger ones.
        if minimum<=TARGET_NS:
            return v["deadlines"]["gets"]
        return min(count,budget//(minimum-TARGET_NS))

    n = v["deadlines"]["gets"]
    floor = bin_floor(v["p99_ns"])
    mostly = max(0,n//100-exceptions(floor//5+1))
    # Each of the slowest floor(n/d) GETs took at least its bin floor.
    # A prior wait under SSD_NS leaves at least floor-SSD_NS+1 ns.
    rank = max(0,n//100-exceptions(floor-SSD_NS+1),
               n//1000-exceptions(bin_floor(v["p999_ns"])-SSD_NS+1))
    volume = 0
    for w in data:
        # First give every on-time GET the entire on-time allowance
        # and every late one the longest wait below the SSD threshold.
        excess = (w["blocked_ns"]-(w["gets"]-w["late"])*(TARGET_NS-1)
                  -w["late"]*(SSD_NS-1))
        if excess>0:
            extra = w["max_ns"]-SSD_NS+1
            check(extra>0 and extra*w["late"]>=excess,"impossible waiting time")
            volume += (excess+extra-1)//extra
    check(max(volume,rank)<=v["timing"]["after_get"]+v["timing"]["after_set"],
          "more long waits than blocked GETs")
    return [count,n//100,mostly,rank,volume,max(volume,rank)]


def runtimes(data,binary):
    check(len(data)==4,"missing cross-runtime case")
    builds = data[0]["binaries"]
    check(set(builds)=={"towerd","towerd_seastar"} and builds["towerd"]==binary
          and len(bytes.fromhex(builds["towerd_seastar"]))==32,"runtime executable mismatch")
    rows = []
    for r,stats in zip(data,bursts(data,checked=144),strict=True):
        writer,cached,joined,probes,_,_,clean,wraps = stats
        check(r["binaries"]==builds and 0<r["packed"]<=joined and not r["cold_writes"] and
              len(r["images"])==4 and all(len(bytes.fromhex(h))==32 for h in r["images"]),
              "invalid cross-runtime recovery")
        rows.append([writer,cached,clean,joined,r["packed"],probes,wraps,r["checked"]])
    return rows


def report(counter,folder=ARCHIVE):
    shape = measure(counter,0,1048576,4,2)
    evidence,traffic,latency,recovery,waits = {},[],[],[],[]
    controls = None
    for name in ORDER:
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        prep = []
        v = audit(path/"epochs",report=prep.append)
        ledger = validate(name,row,shape,prep,v)
        common = row["binaries"],[(a["changed"],a["queries"],a["hits"]) for a in prep[:3]]
        if controls is None:
            controls = common
        check(common==controls,"different executables or initial draws")
        evidence[name] = row,shape,prep,v
        cold = row["verification"]
        recovery.append([name,v["replies"],v["acknowledged_sets"],v["changed"],v["unresolved"],
                         cold["pending_previous"],cold["pending_attempted"],cold["checked"],
                         sum(row["read"]["bytes_written"])])
        if ledger is None:
            continue
        traffic.append([name,*ledger])
        data = list(windows(path))
        d = v["deadlines"]
        check(len(data)==60 and v["peak_backlog"]==max(w["backlog"] for w in data)
              and sum(w["late"] for w in data)==d["late"],"incomplete windows")
        worst = max(data,key=lambda w:w["late"])
        waits.append([name,*wait_bounds(v,data)])
        latency.append([name,f'{v["p99_ns"]/1e6:.3f}',f'{v["timing"]["rtt_p99_ns"]/1e3:.1f}',
                        f'{v["no_prior_wait"]["p99_upper_ns"]/1e3:.1f}',d["late"],d["missed_seconds"],
                        worst["second"],worst["late"],v["peak_backlog"]])
    table(["Run","Joined","Same page","SET pages","SET commits","Relocated","Cleanups","Bytes","B/value B"],traffic)
    table(["Run","GET p99 ms","Reply p99 µs","Without prior wait µs","Late GETs","Missed s",
           "Worst s","Late in worst s","Peak backlog"],latency)
    table(["Run","Late without wait","Slowest 1%","≥80% waiting","By rank","By time","Wait ≥47.186 ms"],waits)
    table(["Run","Replies","SETs","Changed IDs","Unresolved","Old SET","New SET","Checked","Reopen writes B"],
          recovery)
    cases = []
    builds = None
    for label,file in (("RAM","burst.jsonl"),("Temp","burst-control.jsonl")):
        runtime = [json.loads(line) for line in (folder/file).read_text().splitlines()]
        for case in runtimes(runtime,controls[0]["towerd"]):
            cases.append([label,*case])
        if builds is None:
            builds = runtime[0]["binaries"]
        check(builds==runtime[0]["binaries"],"different runtime builds")
    table(["Files","Writer","Key cache","Cleanups","Joined","Same page","Probes","Wraps","Checked"],cases)
    return evidence


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
