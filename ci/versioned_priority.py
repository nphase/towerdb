# SPDX-License-Identifier: BUSL-1.1
"""Measure a queued SET before another cleaner slice on the versioned schedule."""
import argparse
from bisect import bisect_right
from collections import Counter
import json
from pathlib import Path
import shutil
import sys

from compact_report import check, table
from protect_report import read, validate
from versioned_queue import ORDER
from versioned_queue_report import CLEAN, Observer, controls, verify
from versioned_report import FLOOR, LANES, RATE, SECONDS, TARGET, pack, summary

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/versioned-priority"
SPANS = ("started","later")
SPACE = dict(nvme_set_members=4,nvme_shard_pages=8192,scale_reclaim=1,pace_groups=1,
             reclaim_headroom=0,reclaim_pause_us=0,reclaim_idle_ms=0,pace_reclaim=0,
             reclaim_duty_pct=0,wide_reclaim=0,reuse_reclaim_reads=1)


def split_slices(intervals, start, stop):
    """Keep neighboring slices separate. A tie at arrival goes to later."""
    begins, ends = intervals
    check(start <= stop, "negative owner wait")
    i = bisect_right(ends,start)
    active = later = 0
    while i < len(begins) and begins[i] < stop:
        if begins[i] < start:
            active += min(stop,ends[i])-start
        else:
            later += min(stop,ends[i])-begins[i]
        i += 1
    check(0 <= active <= active+later <= stop-start, "invalid cleaner coverage")
    return active,later


class Priority(Observer):
    def cleaners(self, slices):
        # Snapshot validates complete, ordered, non-overlapping maintenance.
        self.times = [([t[0] for _,t in owner],[t[-1] for _,t in owner]) for owner in slices]
        self.previous = [None]*LANES
        self.replays = [[0,0] for _ in range(LANES)]
        self.priority = [Counter() for _ in range(SECONDS)]

    def observe(self, row, stamps, parts, waiting):
        super().observe(row,stamps,parts,waiting)
        lane = row[0]-1
        due = stamps[0]
        c = self.priority[due//10**9]
        wait,dispatch,reply = parts[:3]
        is_get = row[2] == 1
        prior = self.previous[lane]
        spans = (0,0)
        if is_get:
            if prior is not None:
                c["following"] += 1
                c["blocked"] += wait > 0
                c["prior_late"] += wait >= TARGET
                c["following_late"] += stamps[2]-due >= TARGET
                c["behind_cleaning"] += wait >= TARGET and sum(prior) >= TARGET
                c["behind_started"] += wait >= TARGET and prior[0] >= TARGET
                c["behind_later"] += wait >= TARGET and prior[1] >= TARGET
            self.previous[lane] = None
        else:
            spans = split_slices(self.times[row[4]],row[16] or row[5],row[6])
            self.previous[lane] = spans
            c["any"] += sum(spans)>0
            c["both"] += min(spans)>0
            c["late"] += sum(spans)>=TARGET
            for key,ns in zip(SPANS,spans,strict=True):
                c[key] += ns
                c[key+"_count"] += ns>0
                c[key+"_late"] += ns>=TARGET
        for k, key in enumerate(SPANS):
            # Replay the whole lane so one SET can affect several later GETs.
            finish = max(due,self.replays[lane][k])+dispatch+reply-min(spans[k],reply)
            check(finish <= stamps[2],"impossible completion")
            self.replays[lane][k] = finish
            if is_get:
                c[key+"_replay"] += finish-due >= TARGET
                c[key+"_long"] += finish-due >= FLOOR

    def finish(self, row):
        return dict(super().finish(row),priority=self.priority)


def resources(row,enabled,watched):
    controls(row,True,watched)
    check(row["space"] == dict(SPACE,yield_reclaim=int(enabled)) and len(row["cleaning"]) == 4,
          "different read policy, geometry or cleaning mode")
    grants = 0
    fields = {"min_free_pages","extra_slices","early_slices","limit_hits","paced_groups"}
    if enabled:
        fields.add("reclaim_yields")
    for c,s in zip(row["cleaning"], row["owners"], strict=True):
        n = c.get("reclaim_yields",0)
        check(set(c)==fields and all(type(v) is int and v >= 0 for v in c.values()) and
              3 <= c["min_free_pages"] <= 8190-s["ring_data_pages"] and
              c["early_slices"] <= c["extra_slices"] and
              n <= min(s["async_commits"],s["ring_async_commits"]+1),
              "inconsistent priority or space counters")
        grants += n
    check(bool(grants)==enabled,"priority did not run")
    return grants


def verify_priority(data,row):
    metrics = verify(data,row)
    counters = data["queue"]["priority"]
    check(len(counters)==SECONDS, "missing arrival windows")
    result = Counter()
    for window,part,sample in zip(counters,data["queue"]["seconds"],data["windows"],strict=True):
        c = Counter(window)
        p = part["put"]
        g = sum((Counter(v) for k,v in sample["paths"].items() if k!="set"),Counter())
        check(all(type(v) is int and v>=0 for v in window.values()) and
              c["started"]+c["later"] == sum(p[k] for k in CLEAN) and
              c["any"]+c["both"] == c["started_count"]+c["later_count"] and
              c["late"] == p["clean_late"] <= c["any"] <= p["n"] and
              c["blocked"] == g["after_set"] <= c["following"] <= g["count"] and
              c["prior_late"] <= c["blocked"] and
              c["behind_cleaning"] <= c["prior_late"] <= c["following_late"] <= g["late"],
              "invalid queue or following GET totals")
        for key in SPANS:
            check(c["both"] <= c[key+"_count"] <= c["any"] and
                  c[key+"_late"] <= min(c["late"],c[key+"_count"]) and
                  c[key+"_late"]*TARGET <= c[key] and
                  c["behind_"+key] <= c["behind_cleaning"] and
                  part["replay"]["put_clean"] <= c[key+"_replay"] <= g["late"] and
                  part["replay"]["put_clean_long"] <= c[key+"_long"] <= min(c[key+"_replay"],g["long"]),
                  "invalid overlap replay")
        result.update(c)
    check(result["following"] <= row["SET"]["samples"] and
          result["behind_cleaning"] <= result["late"] and
          all(result["behind_"+k] <= result[k+"_late"] for k in SPANS), "following SET count")
    return metrics,result


def report(root=ARCHIVE):
    runs, traces, binaries, seen = [], [], {}, set()
    for i,(enabled,watched) in enumerate(ORDER,1):
        folder = root/f"protect-priority-{i}"
        row = read(folder)
        grants = resources(row,enabled,watched)
        for key,value in (("client",row["client_binary"]),(watched,row["server_binary"])):
            check(len(value)==64 and binaries.setdefault(key,value)==value,"binary changed")
        if watched:
            data = json.loads((folder/"timing").read_text())
            for digest in (data["server_sha256"],data["client_sha256"],data["queue"]["watch_sha256"]):
                check(len(digest)==64 and digest not in seen,"trace reused")
                seen.add(digest)
            g,_,_,replay = summary(row,data,"linux")
            metrics,c = verify_priority(data,row)
            traces.append((i,metrics,c,g))
            late,missed = g["late"],replay["missed"]
        else:
            check(not (folder/"timing").exists(),"unexpected recording")
            d = validate(row,True,1,512)
            late,missed = d["late"],d["missed"]
        runs.append((i,row,grants,late,missed))
    table(["Run","Priority","Traced","GET p99 µs","GET p99.9 µs","SET p99 µs","Late GETs",
           "Seconds missed","Unfinished","Drain ms"],
          [(i,"on" if n else "off","yes" if r["recorded"] else "no",
            *(f'{r[k][p]/1000:.1f}' for k,p in (("GET","p99_ns"),("GET","p999_ns"),("SET","p99_ns"))),
            late,missed,r["LOAD"]["completed"]-r["LOAD"]["in_window"],f'{r["LOAD"]["drain_ns"]/1e6:.3f}')
           for i,r,n,late,missed in runs])
    table(["Run","Grants","Minimum free pages","Extra slices","Cleaner commits","Relocated pages",
           "Written MiB","Flushes","Recovered"],
          [(i,n,min(c["min_free_pages"] for c in r["cleaning"]),sum(c["extra_slices"] for c in r["cleaning"]),
            sum(c["ring_async_commits"] for c in r["owners"]),sum(c["ring_relocated_pages"] for c in r["owners"]),
            f'{sum(r["device"]["bytes_written"])/2**20:.2f}',sum(c["nvme_flush_commands"] for c in r["owners"]),
            r["checked"]) for i,r,n,_,_ in runs])
    table(["Run","SET queue ms","Active slice ms","Later slices ms","Any slice","Both","SET queue ≥250 µs",
           "Cleaning ≥250 µs","Active ≥250 µs","Later ≥250 µs"],
          [(i,*(f'{v/1e6:.2f}' for v in (m["put"]["queue"],c["started"],c["later"])),
            c["any"],c["both"],m["put"]["late"],c["late"],c["started_late"],c["later_late"])
           for i,m,c,_ in traces])
    table(["Run","GET after SET","Late","Blocked","Prior alone ≥250 µs","After cleaning",
           "After active slice","After later slices"],
          [(i,*(c[key] for key in ("following","following_late","blocked","prior_late","behind_cleaning",
                                   "behind_started","behind_later"))) for i,_,c,_ in traces])
    table(["Run","Threshold","Observed","No active slice wait","No later slice wait",
           "No cleaning wait","No SET queue"],
          [(i,label,g[metric],c["started"+name],c["later"+name],m["replay"]["put_clean"+suffix],
            m["replay"]["put_queue"+suffix]) for i,m,c,g in traces for label,metric,name,suffix in
           (("250 µs","late","_replay",""),("47.186 ms","long","_long","_long"))])


def bundle(src, dest):
    dest.mkdir()
    for i,(_,watched) in enumerate(ORDER,1):
        name = f"protect-priority-{i}"
        source,folder = src/name,dest/name
        if watched:
            pack(source,folder,RATE,observer=Priority(source/"watch"))
        else:
            folder.mkdir()
            for key in ("client","result"):
                shutil.copyfile(source/key,folder/key)
        print(f"Packed {name}",file=sys.stderr,flush=True)
    report(dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pack",type=Path,nargs=2,metavar=("INPUT","OUTPUT"))
    args = parser.parse_args()
    if args.pack:
        bundle(*args.pack)
    else:
        report()
