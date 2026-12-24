# SPDX-License-Identifier: BUSL-1.1
"""Verify the 270-second stream on a cold, partially cached SPDK ring."""
from pathlib import Path
import json
import sys

from desktop_path import ROOT, digest
from compact_report import table, check
from protect_report import FLOOR, counters, schedule, window_bound
from versioned_priority import resources

sys.path.insert(0,str(ROOT/"tools"))
from stream_check import fields,verify

ARCHIVE = ROOT/"docs/results/versioned-soak/protect-stream-1"


def validate(row, path, *, watched=False, seconds=270):
    case = "protect-pulse-1" if watched else "protect-stream-1"
    check(row["case"]==case and row["status"]==0 and row["checked"]==8192 and
          row["recovery_bytes"]==[0]*4 and row["client_sha256"]==digest(path), "wrong stream or restart")
    resources(row,False,False)
    plan = dict(keys=8192,value_bytes=8192,capacity=1,key_bytes=256,
                rate=16000,seconds=seconds,clients=16,poll_workers=2,versioned=1,stream_slots=16384,
                windows=1,hot_keys=512,hot_percent=90)
    if watched:
        plan["watch_cpu"] = 7
    with path.open() as f:
        check(fields(f.readline().split())==plan,"wrong versioned stream")
    data = verify(path,deadlines=True,timing=True,wait_bounds=True)
    check(row["stream"] == dict(data,checked=8192,persistent=8192,expired=0) and
          row["elapsed_ns"]>=seconds*10**9+data["deadlines"]["drain_ns"],"inconsistent cold scan")
    parts,_,history = schedule(16000,seconds)
    check(data["history"]==history and len(row["owners"])==4 and row["verified"]==[p[0] for p in parts],
          "different version history")
    info,device = row["info"],row["device"]
    expected = dict(durability="durable",shards=4,native_mtls=1,storage_refusals=0,rejected_commands=0,
                    keys=8192,ring=1,protect_cache=1,cache_mib=16,ring_start_pct=93,ring_cache=1,
                    async_reclaim=1,async_probes=1,work_budgets=1,group_sets=8,read_depth=8)
    check(all(info[k]==v for k,v in expected.items()) and all(len(values)==4 for values in device.values())
          and (info["pages_read"]-row["start_reads"])*4096==sum(device["bytes_read"]) and
          info["pages_written"]==sum(s["pages_written"] for s in row["owners"]),"different storage settings")
    for i,(s,(n,gets,puts)) in enumerate(zip(row["owners"],parts,strict=True)):
        check(s["keys"]==n and s["nvme_flush_commands"]==2*(s["commit_generations"]-1) and
              s["ring_cleanup_pending"]==s["publishing"]==s["inflight"]==0 and
              row["start"][i]["commit_generations"]==row["start"][i]["pages_written"]==1 and
              sum(row["start"][i].values())==2,"publication or settlement")
        counters(s,gets,puts,device["num_read_ops"][i],device["bytes_written"][i],device["bytes_read"][i],True)
    return data


def intervals(path, data):
    """Regroup the verified second rows without averaging percentiles."""
    minutes,bursts = [],[]
    with path.open() as f:
        next(f)
        for start in range(0,data["seconds"],60):
            end = min(start+60,data["seconds"])
            rows = [fields(next(f).split()[1:]) for _ in range(start,end)]
            for w in rows:
                if w["max_ns"] >= FLOOR:
                    bursts.append((w["second"],w["late"],w["own_late"],window_bound(w),
                                   *(f'{w[key]/1e6:.3f}' for key in
                                     ("dispatch_p99_ns","rtt_p99_ns","max_ns")),w["backlog"]))
            gets = sum(w["gets"] for w in rows)
            late = sum(w["late"] for w in rows)
            residual = sum(w["own_late"] for w in rows)
            minutes.append((f"{start+1}–{end}",gets,gets//100,late,residual,
                            sum(w["late"]>w["gets"]//100 for w in rows),
                            max(w["backlog"] for w in rows),rows[-1]["peak_kib"]))
        tail = fields(next(line for line in f if line.startswith("GET_LATE ")).split()[1:])
    reply = tail["both"]+tail["rtt_only"]
    own = data["no_prior_wait"]["late_lower"]
    check(0 <= reply <= own and sum(m[3] for m in minutes) == data["late_gets"] and
          sum(m[4] for m in minutes) == own, "inconsistent late GET groups")
    table(["Seconds","GETs","Allowance","Late","Late after subtraction","Missed seconds",
           "Peak boundary backlog","Client peak KiB"],minutes)
    table(["Late GETs","On time after removing prior wait","Reply alone ≥250 µs",
           "Still late with reply <250 µs"],[(data["late_gets"],data["late_gets"]-own,reply,own-reply)])
    table(["Second","Late","Late after subtraction","Minimum GETs waiting ≥47.186 ms",
           "Dispatch p99 ms","Reply p99 ms","Maximum GET ms","End backlog"],bursts)


def report(folder=ARCHIVE):
    row = json.loads((folder/"result").read_text())
    data = validate(row,folder/"client")
    d, wait = data["deadlines"], data["no_prior_wait"]
    table(["GETs","SETs","GET p99 µs","GET p99.9 µs","SET p99 µs","Late GETs","Late after subtraction",
           "Missed seconds","Longest streak","Final backlog","Drain ms"],
          [(d["gets"],data["commands"]-d["gets"],f'{data["get_p99_ns"]/1e3:.1f}',
            f'{data["get_p999_ns"]/1e3:.1f}',f'{d["set_p99_ns"]/1e3:.1f}',d["late"],wait["late_lower"],
            d["missed_seconds"],d["longest_miss_seconds"],d["final_backlog"],f'{d["drain_ns"]/1e6:.3f}')])
    table(["Client peak KiB","Peak records per socket","Changed keys","GETs after update",
           "Target MiB written","Cleaner commits","Relocated pages","Flushes","Cold checks"],
          [(data["client_peak_kib"],data["peak_per_lane"],data["history"]["changed_keys"],
            data["history"]["updated_gets"],f'{sum(row["device"]["bytes_written"])/2**20:.2f}',
            *(sum(s[k] for s in row["owners"]) for k in
              ("ring_async_commits","ring_relocated_pages","nvme_flush_commands")),row["checked"])])
    intervals(folder/"client",data)


def verify_cross(row,path,writer):
    info,io = row["info"],row["device"]
    with path.open() as f:
        check(fields(f.readline().split())==dict(keys=2048,value_bytes=8192,capacity=1,key_bytes=256,
              rate=16000,seconds=12,clients=16,poll_workers=2,versioned=1,stream_slots=16384,
              windows=1,hot_keys=128,hot_percent=90),"wrong cross-runtime stream")
    check(row["case"]==f"cross-{writer}" and row["status"]==0 and row["checked"]==2048 and
          row["recovery_bytes"]==0 and digest(path)==row["client_sha256"] and
          row["cold_seastar"]==1-writer and row["reopened"]==info["commit_generations"] and
          row["start"]==dict(pages_written=1,commit_generations=1,pages_read=2,nvme_read_commands=0),
          "wrong runtime or recovered state")
    data = verify(path,deadlines=True,timing=True,wait_bounds=True)
    check(row["stream"]==dict(data,checked=2048,persistent=2048,expired=0) and
          row["elapsed_ns"]>=12*10**9+data["deadlines"]["drain_ns"],"cross-runtime scan")
    settings = dict(seastar=writer,durability="durable",storage_refusals=0,rejected_commands=0,
                    keys=2048,ring=1,protect_cache=1,cache_mib=4,ring_start_pct=93,ring_cache=1,
                    async_reclaim=1,async_probes=1,work_budgets=1,group_sets=8,read_depth=8)
    check(all(info[k]==v for k,v in settings.items()) and
          info["nvme_flush_commands"]==2*(info["commit_generations"]-1) and
          (info["pages_read"]-2)*4096==io["bytes_read"], "cross-runtime storage settings")
    gets = data["deadlines"]["gets"]
    counters(info,gets,data["commands"]-gets,io["num_read_ops"],io["bytes_written"],io["bytes_read"],False)
    return data


def cross(root=ARCHIVE.parent):
    order = ("Native","Seastar")
    seen,rows = set(),[]
    for writer in range(2):
        folder = root/f"cross-{writer}"
        row = json.loads((folder/"result").read_text())
        data = verify_cross(row,folder/"client",writer)
        binaries = row["binaries"]
        check(set(binaries)=={"latency","towerd","towerd_seastar"} and
              all(len(h)==64 for h in binaries.values()),"missing cross-runtime builds")
        seen.add((data["digest"],*sorted(binaries.items())))
        d,s = data["deadlines"],row["info"]
        rows.append((order[writer],order[1-writer],d["gets"],data["commands"]-d["gets"],
                     s["ring_wraps"],s["nvme_flush_commands"],row["reopened"],row["checked"],
                     row["recovery_bytes"]))
    check(len(seen)==1,"version history or build changed across runtimes")
    table(["Writer","Reader","GETs","SETs","Ring wraps","Flushes","Generation","Cold checks",
           "Recovery bytes written"],rows)


if __name__=="__main__":
    if sys.argv[1:2] == ["--cross"]:
        cross(Path(sys.argv[2]) if len(sys.argv)>2 else ARCHIVE.parent)
    else:
        report(Path(sys.argv[1]) if len(sys.argv)>1 else ARCHIVE)
