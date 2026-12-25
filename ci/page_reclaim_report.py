# SPDX-License-Identifier: BUSL-1.1
"""Compare automatic FIFO windows, controller traffic and cold recovery."""
import argparse
import hashlib
import json
from pathlib import Path

from continuous_report import Plan, ROOT, audit, bursts, check, measure, table, validate_schedule, windows
from page_lap_trial import BLOCKS, FULL_KEYS, KEYS, PAGES, NAMES
from shared_page_report import account, wait_bounds

ARCHIVE = ROOT/"docs/results/page-reclaim"
ORDER = ("four","reuse","pages","pages2","reuse2","four2","cut")
KINDS = ("read","data","descriptor","flush")
FIELDS = ("commands","late","late_gap","slow","slow_gap","total_ns","max_ns","pending","oldest_ns")
EXTRA = ("ring_page_extended_commits","ring_page_extra_extents")


def sample(row,stage,mode):
    info = row[stage]
    settings = dict(reclaim_by_page=int(mode=="pages"),reuse_reclaim_reads=int(mode!="four"),
                    wide_reclaim=0,coalesce_reclaim=1,coalesce_reclaim_reads=1,nvme_stats=1)
    check(info["settings"]==settings and all(type(n) is int for n in info["settings"].values())
          and len(info["owners"])==4,"wrong active cleanup options")
    names = {"ring_async_reads","ring_async_reads_saved","ring_async_extents","ring_async_writes",
             "ring_reclaim_read_pages","ring_reclaim_reused_pages","ring_limit_hits"}
    if mode=="pages":
        names.update(EXTRA)
    for owner in info["owners"]:
        check(set(owner)==names|{f"nvme_{k}_{f}" for k in KINDS for f in FIELDS} and
              all(type(n) is int and n>=0 for n in owner.values()),"invalid I/O fields")
        check(owner["ring_limit_hits"]==0 and
              (stage=="settled_io" or not any(owner[k] for k in names)) and
              (stage!="initial_io" or not any(owner.values())),"unexpected cleanup or initial I/O")
    return info["owners"]


def interval(a,b):
    # Maxima are cumulative, never subtract them to estimate a window maximum.
    delta = {k:b[k]-a[k] for k in a}
    check(min(delta.values())>=0,"counter decreased")
    for kind in KINDS:
        prefix = f"nvme_{kind}_"
        n,late,gap,slow,long,total,_,pending,oldest = (delta[prefix+f] for f in FIELDS)
        top = b[prefix+"max_ns"]
        check(not pending and not oldest and 0<=long<=gap<=late<=n and
              0<=slow-long<=late-gap and
              (late-slow)*250000+slow*5000000<=total<=n*top and
              top<=b[prefix+"total_ns"] and
              (top>=250000)==bool(b[prefix+"late"]) and (top>=5000000)==bool(b[prefix+"slow"]),
              "invalid command distribution")
        if top>a[prefix+"max_ns"]:
            check(top<=total and (top<250000 or late) and (top<5000000 or slow),"missing maximum")
    return delta


def validate(name,row,shape,prep,v):
    cut = name=="cut"
    mode = "pages" if cut else name.rstrip("2")
    p = Plan(1048576,4 if cut else 3,20)
    check(name in ORDER and row["policy"]=="separate" and row["cleanup_window"]==mode and
          v.get("pipeline_depth",0)==(16 if cut else 0),"wrong cleanup or pipeline")
    validate_schedule(row,shape,prep,v,p,63 if cut else 0)
    return validate_io(row,shape,p,v,mode,cut)


def validate_io(row,shape,p,v,mode,cut,*,sector=4096):
    device = row["initial_device"]
    check(set(device)==set(row["written"]) and device["bytes_written"]==[3*4096]*4 and
          all(len(vals)==4 and all(type(n) is int and n>0 for n in vals) for vals in device.values()),
          "wrong initial target")
    start,loaded = (sample(row,stage,mode) for stage in ("initial_io","loaded_io"))
    for i,owner in enumerate(shape["owners"]):
        d = interval(start[i],loaded[i])
        check(device["bytes_read"][i]%sector==0 and
              device["bytes_read"][i]>=sector*device["num_read_ops"][i] and
              d["nvme_descriptor_commands"]==owner["groups"] and
              d["nvme_flush_commands"]==2*owner["groups"] and
              d["nvme_data_commands"]==owner["packed"]["commands"],"wrong preload traffic")
    if cut:
        check(not {"publication","settlement","settled_io"}.intersection(row) and
              row["startup"]==dict(keys=0,join_reclaim_set=0,pack_reclaim_set=0,
                                   pack_reclaim_records=1,pack_appends=1,ring_start_pct=90),
              "wrong interrupted writer")
        check(v["unresolved"]>p.clients and v["pending_sets"]>0 and "pipeline" not in v,
              "did not interrupt overlapping commands")
        return None
    end = sample(row,"settled_io",mode)
    extra = [b.get(EXTRA[1],0) for b in end]
    ledger = account(row,shape,p,v,extra_extents=extra)
    totals = dict.fromkeys(end[0],0)
    for i,b in enumerate(end):
        d = interval(loaded[i],b)
        for k in totals:
            totals[k] += d[k]
        o,g = row["completed"][0][i],row["publication"][i]
        clean = g["ring_async_commits"]
        retired,moved = o["ring_retired_pages"],o["ring_relocated_pages"]
        reads,carry = b["ring_reclaim_read_pages"],b["ring_reclaim_reused_pages"]
        extended = b.get(EXTRA[0],0)
        check((mode=="pages")==bool(extended) and extended<=clean and
              extended<=extra[i]<=8*extended and clean+3*extended+extra[i]<=retired and
              0<b["ring_async_extents"]<=moved<=3*b["ring_async_extents"] and
              b["ring_async_extents"]+g["ring_packed_pages_saved"]-g["ring_repack_shrunk_pages"]
              <=4*clean+extra[i],"inconsistent page window")
        check(retired<=reads and reads+carry<=12*clean and
              (carry==0 if mode=="four" else carry>0 and reads-retired<12) and
              0<b["ring_async_reads"]<=2*clean and 0<b["ring_async_writes"]<=2*clean and
              b["ring_async_reads"]+b["ring_async_reads_saved"]<=5*clean,"invalid cleaner reads or writes")
        other = b["nvme_read_commands"]-b["ring_async_reads"]
        pages = (row["written"]["bytes_read"][i]-device["bytes_read"][i])//4096-reads
        appended = o["pages_written"]-2-o["commit_generations"]-g["mset_pages"]-moved
        check(b["nvme_descriptor_commands"]==o["commit_generations"]-1==g["async_commits"]+clean and
              b["nvme_flush_commands"]==2*b["nvme_descriptor_commands"] and
              g["async_commits"]-g["mset_commits"]<=d["nvme_data_commands"]-b["ring_async_writes"]<=appended and
              b["nvme_read_commands"]==row["written"]["num_read_ops"][i]-device["num_read_ops"][i] and
              0<other<=pages<=3*other,"target and owner traffic disagree")
    return ledger,totals

def lap_counts(by_page,full):
    # Each record has a separate extent. The last seed must be the
    # first one to cross the 75% automatic cleanup threshold.
    n = carry = 0
    keys = FULL_KEYS if full else KEYS
    sizes = [3 if full or i==10 else 1 for i in range(keys)]
    remaining = sum(sizes)
    trigger = ((BLOCKS-2-5)*75+99)//100
    check(remaining-sizes[-1]<trigger<=remaining,"incorrect cleanup threshold")
    destination = remaining
    commits = reads = writes = reused = extended = extra = wraps = 0
    while remaining:
        window = min(12,remaining)
        reads += window>carry
        reused += carry
        used = count = 0
        writes += 1
        while n<keys and count<(12 if by_page else 4) and used+sizes[n]<=window:
            if destination+sizes[n]>BLOCKS-2:
                wraps += 1
                writes += count>0
                destination = 0
            destination += sizes[n]
            used += sizes[n]
            n += 1
            count += 1
        check(used>0,"incomplete lap")
        remaining -= used
        carry = window-used
        commits += 1
        extended += count>4
        extra += max(0,count-4)
    counts = dict(ring_async_commits=commits,ring_async_extents=keys,ring_async_reads=reads,
                  ring_async_writes=writes,ring_reclaim_read_pages=sum(sizes),ring_reclaim_reused_pages=reused,
                  ring_scanned_extents=keys,ring_relocated_pages=sum(sizes),ring_wraps=wraps,
                  nvme_descriptor_commands=keys+commits,nvme_flush_commands=2*(keys+commits),
                  nvme_data_commands=keys+writes,reclaim_by_page=int(by_page),
                  reuse_reclaim_reads=1,coalesce_reclaim_reads=1)
    check(set(counts)==set(NAMES) and wraps==1 and sum(sizes)==(3*FULL_KEYS if full else PAGES),
          "incorrect lap geometry")
    if by_page:
        counts.update(ring_page_extended_commits=extended,ring_page_extra_extents=extra)
    return counts


def laps(cases,binary):
    check(len(cases)==8,"missing runtime, size or control")
    blank = hashlib.sha256(bytes(BLOCKS*4096)).hexdigest()
    rows = []
    for i,row in enumerate(cases):
        full,seastar,by_page = i>=4,i%4>=2,bool(i%2)
        end = lap_counts(by_page,full)
        keys = end["ring_scanned_extents"]
        # A single namespace starts with one initial descriptor. The
        # two additional guard writes belong to multi-owner sets only.
        total = 4096*(1+end["nvme_descriptor_commands"]+2*end["ring_relocated_pages"])
        builds = row["binaries"]
        check(row["writer_seastar"] is seastar and row["reader_seastar"] is (not seastar) and
              row["by_page"] is by_page and row["full"] is full and row["checked"]==keys and
              builds==cases[0]["binaries"] and builds["towerd"]==binary and
              len(bytes.fromhex(builds["towerd_seastar"]))==32 and
              row["images"][1:]==[blank]*3 and row["images"][0]!=blank and
              all(len(bytes.fromhex(h))==32 for h in row["images"]) and
              row["cold_writes"]==[0]*4 and row["written"]==[total,0,0,0] and
              row["end"]==end and all(type(n) is int for n in row["end"].values()),
              "inconsistent single-lap recovery")
        # The single-owner image has no variable identity or timestamps.
        # Full-size extents fill the window after four records in either
        # mode, so even the sequence of persisted descriptors must match.
        reference = cases[4 if full else int(by_page)]
        check(row["images"]==reference["images"],"different image for equivalent publications")
        rows.append(["8 KiB" if full else "Mixed","Seastar" if seastar else "Native","Native" if seastar else "Seastar",
                     "pages" if by_page else "reuse",end["ring_async_commits"],end["ring_async_reads"],
                     end["ring_async_writes"],end["nvme_flush_commands"],total,row["checked"],sum(row["cold_writes"])])
    return rows


def backlog(data):
    # Same threshold and one drain second as the longer continuous run.
    groups = list(bursts(data))
    marked = {w["second"] for group in groups for w in group}
    other = [w for w in data if w["second"] not in marked]
    check(len({w["second"] for w in data})==len(data) and other,"missing comparison seconds")
    labels = ", ".join(f'{g[0]["second"]}–{g[-1]["second"]}' for g in groups)
    late = sum(w["late"] for w in other)
    return [labels or "–",sum(w["late"] for w in data)-late,
            sum(w["own_late"] for w in data if w["second"] in marked),
            len(other),late,sum(w["gets"] for w in other)//100,
            sum(w["late"]>w["gets"]//100 for w in other)]


def report(counter,folder=ARCHIVE):
    shape = measure(counter,0,1048576,4,2)
    evidence,timing,traffic,cleanup,commands,recovery = {},[],[],[],[],[]
    delays = []
    controls = None
    for name in ORDER:
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        prep = []
        v = audit(path/"epochs",report=prep.append)
        result = validate(name,row,shape,prep,v)
        common = row["binaries"],[(r["changed"],r["queries"],r["hits"]) for r in prep[:3]]
        if controls is None:
            controls = common
        check(common==controls,"different executables or initial draws")
        evidence[name] = row,shape,prep,v
        cold = row["verification"]
        recovery.append([name,v["replies"],v["acknowledged_sets"],v["unresolved"],v["pending_sets"],
                         cold["pending_previous"],cold["pending_attempted"],cold["checked"],
                         sum(row["read"]["bytes_written"])])
        if result is None:
            continue
        ledger,io = result
        traffic.append([name,*ledger[2:]])
        retired = sum(o["ring_retired_pages"] for o in row["completed"][0])
        cleanup.append([name,io["ring_reclaim_read_pages"],retired,io["ring_reclaim_reused_pages"],
                        io["ring_async_reads"],io["ring_async_writes"],io.get(EXTRA[0],0),io.get(EXTRA[1],0)])
        def total(field):
            return sum(io[f"nvme_{kind}_{field}"] for kind in KINDS)
        commands.append([name,*(io[f"nvme_{k}_commands"] for k in KINDS),total("commands"),
                         total("late"),total("slow"),total("slow_gap")])
        data = list(windows(path))
        d,t = v["deadlines"],v["timing"]
        check(len(data)==60 and v["peak_backlog"]==max(w["backlog"] for w in data)
              and sum(w["late"] for w in data)==d["late"],"incomplete windows")
        delays.append([name,*backlog(data)])
        own,_,mostly,_,_,long = wait_bounds(v,data)
        timing.append([name,f'{v["p99_ns"]/1e6:.3f}',f'{t["dispatch_p99_ns"]/1e6:.3f}',
                       f'{t["rtt_p99_ns"]/1e3:.1f}',d["late"],own,mostly,long,v["peak_backlog"]])
    cases = [json.loads(line) for line in (folder/"laps.jsonl").read_text().splitlines()]
    cross = laps(cases,controls[0]["towerd"])
    table(["Run","GET p99 ms","Send p99 ms","Reply p99 µs","Late GETs","Still late","≥80% waiting",
           "Wait ≥47.186 ms","Peak backlog"],timing)
    table(["Run","Backlog and drain (s)","Late","Still late","Other s","Other late","Allowed","Other missed s"],delays)
    table(["Run","Fetched pages","Retired","Reused","Reads","Writes","Extended commits","Extra extents"],cleanup)
    table(["Run","SET pages","SET commits","Relocated","Cleanups","Bytes","B/value B"],traffic)
    table(["Run","Reads","Data","Descriptors","Flushes","Commands","≥250 µs","≥5 ms","With gap"],commands)
    table(["Run","Replies","SETs","Unresolved","Pending SETs","Old IDs","New IDs","Checked","Reopen writes B"],
          recovery)
    table(["Values","Writer","Reader","Mode","Cleanups","Cleanup reads","Cleanup writes","Total flushes","Bytes","Checked",
           "Reopen writes B"],cross)
    return evidence


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
