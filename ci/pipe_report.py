# SPDX-License-Identifier: BUSL-1.1
"""Check the private two-host benchmark, paired timings and cold recovery."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from arrival_depth import CAUSES, limits
from cycle_ledger import replay
from deadline_report import DeadlineCounts
from durable_report import check
from fill_report import check_replies
from pipe_pair import cases, KEYS, SECONDS, SUSTAIN_SECONDS
from pipe_timing import CAPS, FIELDS, SPLITS, TARGET, join
from stream_check import check_waits
from wire_hosts import same_pair

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/pipeline/hosts.jsonl"


def verify_group(g):
    t,n = g["times"],g["n"]
    check(set(g) == {"n","reads","negative","late","times",*SPLITS} and set(t) == set(FIELDS)
          and all(type(v) is int and 0 <= v <= n for k,v in g.items() if k != "times"),
          "invalid GET group")
    for k,values in t.items():
        total,p99,late = values
        check(all(type(v) is int for v in values) and 0 <= late <= n and
              (n or not any(values)) and
              (p99 >= TARGET) == (late > n//100) and
              (k in ("outside","without_io","without_server") or
               (p99 >= 0 and total >= max((n//100+1)*p99,late*TARGET))), "bad stage rank")
    def total(key):
        return t[key][0]
    check(total("elapsed") == total("dispatch")+total("rtt") and
          total("rtt") == total("server")+total("outside") and
          total("server") == sum(total(k) for k in ("queue","io","handoff","other")) and
          total("without_server") == total("elapsed")-total("server") and
          total("without_io") == total("elapsed")-total("io") and
          t["without_server"][2] <= t["without_io"][2] <= t["elapsed"][2] == g["late"] and
          t["outside"][2] == g["outside"]+g["both"] and
          t["io"][2] <= g["reads"] and t["outside"][2] <= t["without_server"][2] and
          all(t[k][2] <= t["server"][2] and t[k][1] <= t["server"][1]
              for k in ("queue","io","handoff","other")) and
          t["without_server"][1] <= t["without_io"][1] <= t["elapsed"][1] and
          t["outside"][1] <= min(t["rtt"][1],t["without_server"][1]) and
          g["server"]+g["both"] <= t["server"][2] <= g["server"]+g["both"]+g["negative"] and
          sum(g[k] for k in SPLITS) == t["rtt"][2] <= g["late"], "stage accounting")


def verify_trace(row):
    t = row["joined"]
    check(len(bytes.fromhex(t["trace"])) == 32 and len(t["free"]) == 3, "trace digest or widths")
    owners = row["info"]["owners"]
    first = [o["accepted"] for o in owners].index(6)
    check(t["origins"] == [(first+i+1)%4 for i in range(20)] and
          t["reads"] == [o["async_gets"] for o in owners], "trace route or I/O differs")
    window = row.get("PIPELINE",{"peak":1,"overlapped":0})
    check((t["peak"],t["overlap"]) == (window["peak"],window["overlapped"]), "pipeline occupancy")
    groups = t["free"]+[t["busy"]]
    for g in groups:
        verify_group(g)
    a = row["GET_AHEAD"]
    counts,cap = t["caps"]["late"],t["caps"]["max_ns"]
    observed = sum(g["late"] for g in groups)
    allowed = a["samples"]//100
    check(len(counts) == len(CAPS) and counts == sorted(counts) and
          all(type(n) is int and 0 <= n <= observed for n in counts) and
          counts[0] == sum(g["times"]["without_io"][2] for g in groups) and
          (cap is None) == (observed <= allowed) and
          (cap is None or type(cap) is int and -1 <= cap < TARGET) and
          all((n <= allowed) == (cap is None or c <= cap)
              for c,n in zip(CAPS,counts,strict=True)),"inconsistent read caps")
    check(sum(g["n"] for g in groups) == a["samples"] and t["busy"]["n"] == a["samples"]-a["free"]
          and sum(g["late"] for g in t["free"]) == sum(a["free_"+k] for k in CAUSES)
          and sum(g["times"]["rtt"][2] for g in t["free"]) == a["free_rtt_only"]+a["free_both"]
          and sum(g["times"]["dispatch"][2] for g in t["free"]) == a["free_dispatch_only"]+a["free_both"]
          and all(g["n"] <= row[f"GET_{size}"]["samples"] for g,size in
                  zip(t["free"],(1024,4096,8192),strict=True)), "free connection totals")
    check(all(sum(g["times"][k][0] for g in groups) == row["GET_SUM"][k+"_ns"]
              for k in ("elapsed","dispatch","rtt")) and
          sum(g["late"] for g in groups) == sum(w["late"] for w in row["windows"]) and
          sum(g["reads"] for g in groups) == sum(t["reads"]), "GET totals")


def verify_row(row,position,sustain=False,*,probe_policies=False,isolated=False):
    if isolated:
        from isolated_hosts import schedule
        arms = schedule(row["case"])
        check(1 <= position <= len(arms) and not sustain and not probe_policies,"wrong isolated trial")
        name,rate,record,cache,depth = arms[position-1][0]
    else:
        name,rate,record,cache,depth = list(cases(sustain,probe_policies))[position-1]
    m,owners = row["info"],row["info"]["owners"]
    seconds = SUSTAIN_SECONDS if sustain else SECONDS
    count = rate*seconds
    plan = dict(keys=KEYS,max_value_bytes=8192,clients=20,rate=rate,seconds=seconds,capacity=1,
                mixed_records=1,max_key_bytes=256,write_keys=KEYS,churn_ms=100,windows=1,
                arrival_depth=1,poll_workers=2)
    if depth:
        plan.update(pipeline_depth=depth)
    check(row["case"] == name and row["plan"] == plan and row["pipeline_trial"] == position and
          row["route"] == "mtls" and row["tls"] is True and row["status"] == 0 and
          ("joined" in row) == record and ("PIPELINE" in row) == bool(depth) and
          all(len(bytes.fromhex(row[k])) == 32 for k in ("log","server_binary","client_binary")) and
          min(row["elapsed_ns"],row["server_elapsed_ns"]) >= seconds*10**9 and
          min(row["server_retransmits"],row["client_retransmits"]) >= 0, "workload mismatch")
    check(m["scratch_pcie"] == int(not isolated) and m["scratch_descriptor_pages"] == 512 and
          m["nvme_namespace_pages"] == 131072 and m["scratch_slot"] == (61 if sustain else 121)+position and
          m["scratch_device_pages"] >= (241 if sustain else 545)*131072+2048 and m["cache_mib"] == cache*4 and
          m["shards"] == len(owners) == 4 and m["read_depth"] == m["group_sets"] == 8 and
          m["ring_start_pct"] == 93 and m["poll_us"] == 250 and m["durability"] == "durable"
          and all(m[k] == 1 for k in ("native_mtls","rotate_accept","adaptive_wake","scale_reclaim",
                                      "pack_reclaim","async_reclaim","async_probes","pace_groups","ring"))
          and m["mtls_authenticated"] == m["mtls_handshakes"] == 21 and
          m["mtls_abandoned"] == m["mtls_limit_refused"] == m["storage_refusals"] == 0 and
          [o["cpu"] for o in owners] == [2,4,6,8] and sorted(o["accepted"] for o in owners) == [5,5,5,6],
          "changed storage, network or scheduling")
    check(row["checked"] == sum(row["verified_by_owner"]) == KEYS and
          ("rebind_ns" not in row if isolated else row["rebind_ns"] > 0) and row["reopen_ns"] > 0 and
          row["reopened"] >= m["commit_generations"] and not row["CAPACITY"]["refused"]
          and (not cache or row["reopened_cache_mib"] == 0), "failed restart")
    check_replies(row,m,row["GET"]["samples"],count*17//20,count)
    deadlines = DeadlineCounts()
    for w in row["windows"]:
        deadlines.add(w)
    check_waits(row,deadlines.summary(row["GET"])["late"])
    model,_,digest = replay(row)
    check(model == row["model"] and row["digest"] == digest and
          row["verified_by_owner"] == [e["initial"] for e in model] and
          all(o["async_commits"]+o["joined_sets"] == e["initial"]+e["writes"]
              for o,e in zip(owners,model,strict=True)), "wrong write ledger")
    if depth:
        p = row["PIPELINE"]
        check(1 <= p["peak"] <= depth and 0 <= p["overlapped"] <= count-20 and
              (p["peak"] > 1) == bool(p["overlapped"]) and
              0 <= p["refreshed"] <= row["CHURN"]["updated_reads"], "invalid overlap")
    a = row["GET_AHEAD"]
    check(a["samples"] == count*17//20 and 0 <= a["free"] <= a["samples"] and
          all(0 <= w["late"] <= w["gets"] and 0 <= w["backlog"] <= w["second"]*rate
              for w in row["windows"]) and
          row["windows"][-1]["backlog"] == count-row["LOAD"]["in_window"] and
          0 <= a["p99"] <= a["p999"] <= a["p9999"] <= a["max"] < count//20 and
          all(0 <= a["free_"+k] <= row["GET_LATE"][k] for k in CAUSES) and
          sum(a["free_"+k] for k in CAUSES) <= a["free"] and
          row["GET_LATE"]["blocked"] + sum(a["free_"+k] for k in CAUSES) <= deadlines.late and
          sum(row["GET_LATE"][k] for k in CAUSES) == sum(w["late"] for w in row["windows"]),
          "invalid arrival totals")
    for k,limit in zip(("p99","p999","p9999"),limits(row),strict=True):
        lo,hi = limit["ahead"]
        check(lo <= a[k] <= hi,"arrival rank outside latency bounds")
    if record:
        verify_trace(row)


def verify(rows,sustain=False,*,probe_policies=False):
    order = list(cases(sustain,probe_policies))
    check(len(rows) == len(order) and len({row["log"] for row in rows}) == len(order)
          and len({r["joined"]["trace"] for r in rows if "joined" in r}) ==
          sum(case[2] for case in order), "incomplete or duplicated comparison")
    same_pair(rows,required=True)
    for i,row in enumerate(rows,1):
        verify_row(row,i,sustain,probe_policies=probe_policies)
        check(all(row[k] == rows[0][k] for k in ("server_binary","client_binary")) and
              row["info"]["scratch_device_pages"] == rows[0]["info"]["scratch_device_pages"],
              "different binary or device")


def collect(folder,sustain=False,*,probe_policies=False):
    order = list(cases(sustain,probe_policies))
    row = json.loads((folder/"verified").read_text())
    pos = row["pipeline_trial"]
    check(1 <= pos <= len(order) and folder.name == order[pos-1][0], "unknown trial")
    client = (folder/"client").read_bytes()
    check(len(client) == row["size"] and sha256(client).hexdigest() == row["log"], "client digest")
    if order[pos-1][2]:
        row["joined"] = join(row,client,(folder/"requests.bin").read_bytes())
    else:
        check(not (folder/"requests.bin").exists() and b"\nCLIENT " not in client, "instrumented control")
    verify_row(row,pos,sustain,probe_policies=probe_policies)
    return row


def table(rows):
    print("| Trial | Rate/s | Window | Cache MiB | Trace | GET p99 µs | RTT p99 µs | SET p99 µs | "
          "Queued GETs | Max ahead |")
    print("|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|")
    for r in rows:
        p,a = r["plan"],r["GET_AHEAD"]
        print(f"| {r['pipeline_trial']} | {p['rate']:,} | {p.get('pipeline_depth',1)} | "
              f"{r['info']['cache_mib']} | {'Yes' if 'joined' in r else 'No'} | "
              f"{r['GET']['p99_ns']/1e3:,.1f} | {r['GET']['rtt_p99_ns']/1e3:,.1f} | "
              f"{r['SET']['p99_ns']/1e3:,.1f} | {a['samples']-a['free']:,} | {a['max']:,} |")
    if all("joined" not in r for r in rows):
        return
    print()
    print("| Trial | Free GETs | RTT ≥250 µs | Server only | Outside only | Both | Neither alone | "
          "Late excluding read | Late excluding server |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        if "joined" not in r:
            continue
        groups = r["joined"]["free"]
        counts = [r["pipeline_trial"],sum(g["n"] for g in groups),
                  sum(g["times"]["rtt"][2] for g in groups)]
        counts.extend(sum(g[k] for g in groups) for k in SPLITS)
        counts.extend(sum(g["times"][k][2] for g in groups) for k in ("without_io","without_server"))
        print("| "+" | ".join(f"{n:,}" for n in counts)+" |")


def widths(rows):
    print("| Cache MiB | Value KiB | Free GETs | Dispatch µs | Read µs | Handoff µs | Queue µs | "
          "Other server µs | Outside µs | Scheduled µs |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for cache in (0,512):
        for i,size in enumerate((1,4,8)):
            groups = [r["joined"]["free"][i] for r in rows if "joined" in r
                      and r["info"]["cache_mib"] == cache]
            n = sum(g["n"] for g in groups)
            keys = ("dispatch","io","handoff","queue","other","outside","elapsed")
            means = [sum(g["times"][k][0] for g in groups)/n/1000 for k in keys]
            print(f"| {cache} | {size} | {n:,} | "+" | ".join(f"{v:,.2f}" for v in means)+" |")

def sensitivity(rows):
    print("| Trial | Allowed | Observed | "+" | ".join(f"{c//1000} µs" for c in CAPS)+" | Largest cap µs |")
    print("|"+"---:|"*(len(CAPS)+4))
    for r in rows:
        if "joined" not in r:
            continue
        caps = r["joined"]["caps"]
        cap = caps["max_ns"]
        result = "Already passes" if cap is None else "None" if cap < 0 else f"{cap/1000:.3f}"
        counts = [r["pipeline_trial"],r["GET"]["samples"]//100,
                  sum(w["late"] for w in r["windows"]),*caps["late"]]
        print("| "+" | ".join(f"{n:,}" for n in counts)+f" | {result} |")


def sustained_table(rows):
    print("| Trial | Window | GET p99 µs | GET p99.9 µs | Max GET ms | SET p99 µs | "
          "Late GETs | Worst second p99 µs | Seconds passed | Drain µs |")
    print("|"+"---:|"*10)
    for row in rows:
        g = row["GET"]
        counts = DeadlineCounts()
        for w in row["windows"]:
            counts.add(w)
        m = counts.summary(g)
        worst = max(w["p99_ns"] for w in row["windows"])
        print(f"| {row['pipeline_trial']} | {row['plan'].get('pipeline_depth',1)} | "
              f"{g['p99_ns']/1000:,.1f} | {g['p999_ns']/1000:,.1f} | {g['max_ns']/1e6:,.3f} | "
              f"{row['SET']['p99_ns']/1000:,.1f} | {m['late']:,} | {worst/1000:,.1f} | "
              f"{len(row['windows'])-m['missed_seconds']} | {row['LOAD']['drain_ns']/1000:,.1f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--collect",type=Path)
    cli.add_argument("--sustain",action="store_true")
    cli.add_argument("--results",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    if args.collect:
        print(json.dumps(collect(args.collect,args.sustain),separators=(",",":"),sort_keys=True))
    else:
        records = list(map(json.loads,args.results.read_text().splitlines()))
        verify(records,args.sustain)
        if args.sustain:
            sustained_table(records)
        else:
            table(records)
            print()
            widths(records)
            print()
            sensitivity(records)
