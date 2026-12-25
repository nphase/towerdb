# SPDX-License-Identifier: BUSL-1.1
"""Compare placement within each automatic cleanup at equal arrivals and full drain."""
import argparse
import hashlib
import json
from pathlib import Path

from ten_million_report import SSD_FLOOR, waiting
from continuous_report import Plan, ROOT, audit, check, measure, table, validate_schedule, windows
from page_lap_trial import BLOCKS, PAGES
from page_reclaim_report import KINDS, validate_io
from window_pipeline_report import concentration

ARCHIVE = ROOT/"docs/results/window-pack"
ORDER = ("ordered1","window1","window2","ordered2")
PLAN = Plan(1048576,3,20)


def validate(name,row,shape,prep,v):
    window = name.startswith("window")
    check(name in ORDER and row["policy"]=="separate" and row["cleanup_window"]=="pages" and
          v["pipeline_depth"]==v["pipeline"]["peak"]==16,"incorrect comparison")
    validate_schedule(row,shape,prep,v,PLAN,0)
    ledger,io = validate_io(row,shape,PLAN,v,"pages",False)
    settings = row["packing"]
    check(type(settings["enabled"]) is int and settings["enabled"]==int(window) and
          len(settings["owners"])==4,"wrong packing mode")
    for (count,saved),g,o in zip(settings["owners"],row["publication"],row["completed"][0],strict=True):
        check(type(count) is type(saved) is int and 0<=count<=g["ring_async_commits"] and
              count<=saved<=min(11*count,g["ring_packed_pages_saved"]-g["ring_repack_shrunk_pages"]) and
              (count>0)==window and
              o["ring_relocated_pages"]+saved<=o["ring_retired_pages"],"invalid placement savings")
    return ledger,io


def runtimes(cases,binary):
    check(len(cases)==8,"incomplete runtime comparison")
    blank = hashlib.sha256(bytes(BLOCKS*4096)).hexdigest()
    output = []
    for i,row in enumerate(cases):
        spill,seastar,window = i>=4,i%4>=2,bool(i%2)
        n = 8 if spill else 12
        keys = PAGES-12+n
        moved = (11 if spill else 9)-3*window
        commits = keys+1
        expected = dict(ring_async_commits=1,ring_async_extents=moved-(4 if spill else 0),
                        ring_async_reads=1,ring_async_writes=1,ring_reclaim_read_pages=12,
                        ring_reclaim_reused_pages=0,ring_scanned_extents=n,ring_relocated_pages=moved,
                        ring_wraps=0,nvme_descriptor_commands=commits,nvme_flush_commands=2*commits,
                        nvme_data_commands=commits,reclaim_by_page=1,reuse_reclaim_reads=1,
                        coalesce_reclaim_reads=1,ring_page_extended_commits=1,ring_page_extra_extents=n-4,
                        pack_reclaim_window=int(window),pack_reclaim_records=1,ring_packed_pages_saved=12-moved)
        if window:
            expected.update(ring_repacked_windows=1,ring_window_pages_saved=3)
        written = 4096*(1+commits+PAGES+moved)
        builds = row["binaries"]
        check(row["writer_seastar"] is seastar and row["reader_seastar"] is (not seastar) and
              row["spill"] is spill and row["window"] is window and row["checked"]==keys and
              builds==cases[0]["binaries"] and builds["towerd"]==binary and
              len(bytes.fromhex(builds["towerd_seastar"]))==32 and
              row["images"][1:]==[blank]*3 and row["images"][0]!=blank and
              len(bytes.fromhex(row["images"][0]))==32 and row["images"]==cases[i&~2]["images"] and
              row["cold_writes"]==[0]*4 and row["written"]==[written,0,0,0] and
              row["end"]==expected and all(type(x) is int for x in row["end"].values()),
              "inconsistent cross-runtime publication")
        output.append(["Spill" if spill else "Short","Seastar" if seastar else "Native",
                       "Window" if window else "Ordered",moved,written,keys,sum(row["cold_writes"])])
    return output


def report(counter,folder=ARCHIVE):
    shape = measure(counter,0,PLAN.keys,PLAN.owners,2)
    evidence,traffic,timing,recovery,delays = {},[],[],[],[]
    baseline = None
    for name in ORDER:
        path = folder/name
        row = json.loads((path/"result.json").read_text())
        prep = []
        v = audit(path/"epochs",report=prep.append)
        ledger,io = validate(name,row,shape,prep,v)
        common = row["binaries"],[(r["changed"],r["queries"],r["hits"]) for r in prep]
        if baseline is None:
            baseline = common
        check(common==baseline,"different binaries or workload")
        evidence[name] = row,shape,prep,v
        _,_,incoming,commits,moved,clean,total,amp = ledger
        retired = sum(o["ring_retired_pages"] for o in row["completed"][0])
        wins,saved = map(sum,zip(*row["packing"]["owners"],strict=True))
        traffic.append([name,incoming,commits,clean,retired,moved,wins,saved,total,amp])
        data = list(windows(path))
        d,t = v["deadlines"],v["timing"]
        check(len(data)==60 and v["peak_backlog"]==max(w["backlog"] for w in data) and
              sum(w["late"] for w in data)==d["late"],"incomplete windows")
        timing.append([name,f'{v["p99_ns"]/1e6:.3f}',f'{t["dispatch_p99_ns"]/1e6:.3f}',
                       f'{t["rtt_p99_ns"]/1e6:.3f}',d["late"],d["missed_seconds"],v["peak_backlog"],
                       sum(waiting(w,SSD_FLOOR) for w in data)])
        residual = v["no_prior_wait"]
        late = residual["late_gets"]
        check(residual["late_lower"]==residual["late_upper"]==sum(w["own_late"] for w in data),
              "inconsistent slot wait accounting")
        delays.append([name,f'{residual["p99_lower_ns"]/1e6:.6f}',residual["late_lower"],
                       late["rtt_only"]+late["both"],concentration(data,"own_late")[0],
                       sum(io[f"nvme_{k}_slow"] for k in KINDS),
                       sum(io[f"nvme_{k}_slow_gap"] for k in KINDS)])
        recovery.append([name,v["replies"],v["acknowledged_sets"],io["ring_reclaim_read_pages"],
                         io["nvme_flush_commands"],row["verification"]["checked"],sum(row["read"]["bytes_written"])])
    cases = [json.loads(line) for line in (folder/"runtime.jsonl").read_text().splitlines()]
    cross = runtimes(cases,baseline[0]["towerd"])
    table(["Run","SET pages","SET commits","Cleanups","Retired","Copied","Improved slices","Extra pages saved",
           "Bytes written","B/value B"],traffic)
    table(["Run","GET p99 ms","Send p99 ms","Reply p99 ms","Late GETs","Missed s","Peak backlog",
           "Minimum waits ≥47.185920 ms"],timing)
    table(["Run","Residual p99 floor ms","Still late","Late reply","Excess after removing 3 s",
           "Commands ≥5 ms","With polling gap"],delays)
    table(["Run","Replies","SETs","Cleanup pages read","Flushes","Checked","Reopen writes B"],recovery)
    table(["Records","Writer","Packing","Copied","Bytes written","Checked","Reopen writes B"],cross)
    return evidence


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("counter",help="packed_footprint executable")
    cli.add_argument("--folder",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    report(args.counter,args.folder)
