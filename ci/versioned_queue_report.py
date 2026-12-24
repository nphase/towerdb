# SPDX-License-Identifier: BUSL-1.1
"""Tie observed owner waits to full foreground and cleaner histories."""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys

from compact_report import check, table
from owner_watch import read_timing, snapshot
from protect_report import read, validate
from versioned_queue import FLAGS, COUNTERS, ORDER, counts
from versioned_report import Coverage, FLOOR, LANES, RATE, ROW, SECOND, SECONDS, TARGET, THRESHOLD
from versioned_report import pack, summary

ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/versioned-queue"
CLEAN = ("load","drain","stage","clean_commit")
STAGES = (*CLEAN,"foreground","probe","other")
REPLAY = ("clean","clean_commit","foreground","probe","other","all_queue",
          "get_queue","put_queue","get_clean","put_clean")


def cover(events, commits, probes):
    # Each controller has one publication at a time. Collapse shared
    # foreground barriers before comparing against cleaner slices.
    spans = [Coverage([(t[i],t[i+1]) for code,t in events]) for i in range(4)]
    spans.extend((commits, Coverage(probes)))
    merged = sorted((a,b) for part in spans for a,b in zip(part.starts,part.ends))
    check(all(a[1] <= b[0] for a,b in zip(merged,merged[1:])), "overlapping owner stages")
    return spans


def portion(spans, start, end):
    parts = [sum(b-a for a,b in s.within(start,end)) for s in spans]
    left = end-start-sum(parts)
    check(left >= 0, "overcharged owner queue")
    return (*parts,left)


class Observer:
    def __init__(self, path):
        self.path = path

    def begin(self, raw, publications):
        lo, hi = 2**64, 0
        probes = [[] for _ in range(4)]
        for row in ROW.iter_unpack(raw):
            lo, hi = min(lo,row[5]),max(hi,row[12])
            if row[13]:
                probes[row[4]].append((row[13],row[14]))
        slices = []
        with self.path.open("rb") as f:
            self.digest = sha256(f.read()).hexdigest()
            records = snapshot(f.fileno(),4,lo,hi-lo,timing=True,slices=slices)
            read_timing(f.fileno(),4,lo,hi-lo,records)
            self.observed = [counts(f.fileno(),i) for i in range(4)]
        check(all(code == "C" for owner in slices for code,t in owner), "unexpected expiry")
        self.cleaners(slices)
        self.slice_counts = list(map(len,slices))
        self.spans = [cover(s,c,p) for s,c,p in zip(slices,publications,probes,strict=True)]
        self.clocks = [[0]*len(REPLAY) for _ in range(LANES)]
        self.series = [dict(get=Counter(),short=Counter(),put=Counter(),replay=Counter())
                       for _ in range(SECONDS)]

    def cleaners(self, slices):
        """Optional analysis of complete, individual cleaner intervals."""

    def observe(self, row, stamps, parts, waiting):
        start, stop = row[16] or row[5],row[6]
        lane, get = row[0]-1, row[2]==1
        due = stamps[0]
        w = self.series[due//SECOND]
        _, dispatch, reply, *_ = parts
        values = portion(self.spans[row[4]],start,stop)
        clean = sum(values[:4])
        commit, probe, rest = values[4:]
        check((stop-start,commit) == waiting[1:], "foreground overlap changed")
        band = get and TARGET <= reply < THRESHOLD
        groups = ("get",) if get else ("put",)
        if band:
            groups += ("short",)
        for k in groups:
            c = w[k]
            c["n"] += 1
            c["queue"] += stop-start
            c["late"] += stop-start >= TARGET
            c["clean_late"] += clean >= TARGET
            c["commit_late"] += commit >= TARGET
            c["probe_late"] += probe >= TARGET
            c["other_late"] += rest >= TARGET
            for stage,ns in zip(STAGES,values,strict=True):
                c[stage] += ns
        clocks = self.clocks[lane]
        queue = stop-start
        for i, remove in enumerate((clean,values[3],commit,probe,rest,queue,
                                    queue if get else 0,0 if get else queue,
                                    clean if get else 0,0 if get else clean)):
            finish = max(due,clocks[i])+dispatch+reply-min(remove,reply)
            check(finish <= stamps[2], "replay moved completion later")
            clocks[i] = finish
            if get:
                w["replay"][REPLAY[i]] += finish-due >= TARGET
                w["replay"][REPLAY[i]+"_long"] += finish-due >= FLOOR

    def finish(self, row):
        for i,owner in enumerate(row["owners"]):
            check(owner["ring_async_commits"] == self.slice_counts[i] and
                  all(owner[k]==v for k,v in self.observed[i].items()), "owner counter mismatch")
        return dict(watch_sha256=self.digest,slices=self.slice_counts,seconds=self.series)


def controls(row, advance, watched):
    flags = dict.fromkeys(FLAGS,int(advance)) | dict(probe_scan=0,queued_probe_gets=0)
    check(row["place"] == "linux" and row["recorded"] == watched and
          row["settings"] == flags and len(row["advanced"]) == 4, "wrong scheduling mode")
    total = Counter()
    for a,owner in zip(row["advanced"],row["owners"],strict=True):
        n = owner["async_gets"]+owner["cached_gets"]+owner["unplanned_gets"]
        check(set(a)==set(COUNTERS) and all(type(v) is int and v >= 0 for v in a.values()) and
              (advance or not any(a.values())) and
              a["maintenance_gets"] <= min(a["resumed_gets"],a["maintenance_checks"]) and
              a["independent_gets"] <= min(a["queued_commit_gets"],a["independent_checks"]) and
              a["resumed_gets"]+a["queued_commit_gets"]+a["before_clean_gets"] <= n and
              a["maintenance_checks"] <= 15*owner["ring_async_commits"] and
              a["independent_checks"] <= 15*owner["async_commits"], "invalid owner advances")
        total.update(a)
    check(bool(total["resumed_gets"]+total["before_clean_gets"]+total["queued_commit_gets"]) == advance,
          "enabled policy never advanced a read")
    return total


def verify(data, row):
    q = data["queue"]
    check(len(q["seconds"])==SECONDS and
          q["slices"] == [s["ring_async_commits"] for s in row["owners"]], "wrong cleaner count")
    result = {key:Counter() for key in ("get","put","short","replay")}
    for w, sample in zip(q["seconds"], data["windows"],strict=True):
        check(set(w) == set(result), "missing schedule category")
        paths = sample["paths"]
        get = sum((Counter(p) for k,p in paths.items() if k != "set"),Counter())
        put = Counter(paths["set"])
        for key,n,ns,commit in (("get",get["count"],get["queued"],get["active"]),
                                ("put",put["count"],put["queued"],put["active"]),
                                ("short",get["short"],get["short_queue_ns"],get["short_commit_ns"])):
            c = Counter(w[key])
            if not n:
                check(key == "short" and not c and not (ns or commit or get["short_queued"]),
                      "unexpected empty request class")
                continue
            check(set(c) == {"n","queue","late","commit_late","clean_late","probe_late","other_late",*STAGES} and
                  all(type(v) is int and v>=0 for v in c.values()) and
                  c["n"] == n and c["queue"] == ns == sum(c[k] for k in STAGES) and
                  c["foreground"] == commit and c["late"] <= n and c["late"]*TARGET <= ns and
                  (key!="short" or c["late"] == get["short_queued"]), "queue timing mismatch")
            for prefix, duration in (("commit",commit),("clean",sum(c[k] for k in CLEAN)),
                                     ("probe",c["probe"]),("other",c["other"])):
                check(c[prefix+"_late"] <= c["late"] and c[prefix+"_late"]*TARGET <= duration,
                      "invalid delay count")
            result[key].update(c)
        check(all(w["short"].get(k,0) <= w["get"].get(k,0) for k in w["short"]),
              "subset exceeds population")
        replay, prior = Counter(w["replay"]), Counter(sample["replay"])
        check(set(replay) == {k+suffix for k in REPLAY for suffix in ("","_long")} and
              all(type(v) is int and v>=0 for v in replay.values()), "incomplete queue replay")
        for suffix in ("","_long"):
            check(replay["foreground"+suffix] == prior["no_commit_wait"+suffix] and
                  replay["all_queue"+suffix] == prior["no_queue"+suffix] and
                  replay["clean"+suffix] <= replay["clean_commit"+suffix], "replay disagreement")
            for path in ("get","put"):
                check(max(replay["clean"+suffix],replay[path+"_queue"+suffix]) <=
                      replay[path+"_clean"+suffix], "operation replay disagreement")
        for name in REPLAY:
            check(replay["all_queue"] <= replay[name] <= get["late"] and
                  replay["all_queue_long"] <= replay[name+"_long"] <= min(replay[name],get["long"]),
                  "invalid queue replay")
        result["replay"].update(replay)
    return result


def concentration(windows):
    check(len(windows) == SECONDS and all(0 <= w["late"] <= w["gets"] for w in windows),
          "incomplete or invalid deadline counters")
    worst = sorted(windows,key=lambda w:w["late"],reverse=True)
    total = sum(w["late"] for w in worst)
    # Use the lower median of the individual histogram estimates. This
    # is descriptive only. Keep every arrival in the service percentile.
    middle = sorted(w["p99_ns"] for w in windows)[(SECONDS-1)//2]
    return middle, worst[0]["second"], worst[0]["late"], sum(w["late"] for w in worst[:5]), total


def report(root=ARCHIVE):
    runs, traced, binaries, fingerprints = [], [], {}, set()
    for i,(advance, watched) in enumerate(ORDER,1):
        folder = root/f"protect-queue-{i}"
        row = read(folder)
        total = controls(row,advance,watched)
        for k,digest in (("client",row["client_binary"]),(watched,row["server_binary"])):
            check(len(digest) == 64 and binaries.setdefault(k,digest)==digest, "binary mismatch")
        label = "advance" if advance else "default"
        if watched:
            data = json.loads((folder/"timing").read_text())
            for digest in (data["server_sha256"],data["client_sha256"],data["queue"]["watch_sha256"]):
                check(len(digest)==64 and digest not in fingerprints,"duplicate recording")
                fingerprints.add(digest)
            g, _, _, replay = summary(row,data,"linux")
            metrics = verify(data,row)
            traced.append((i,label,metrics,g))
            late, missed = g["late"], replay["missed"]
        else:
            check(not (folder/"timing").exists(),"unexpected timing input")
            details = validate(row,True,1,512)
            late, missed = details["late"],details["missed"]
        runs.append((i,label,watched,row,late,missed,total))
    table(["Run","Policy","Traced","GET p99 ms","Reply p99 µs","SET p99 ms","Late GETs",
           "Seconds missed","Unfinished","Drain ms"],
          [(i,label,"yes" if watch else "no",f'{r["GET"]["p99_ns"]/1e6:.3f}',
            f'{r["GET"]["rtt_p99_ns"]/1e3:.1f}',f'{r["SET"]["p99_ns"]/1e6:.3f}',
            late,missed,r["LOAD"]["completed"]-r["LOAD"]["in_window"],f'{r["LOAD"]["drain_ns"]/1e6:.3f}')
           for i,label,watch,r,late,missed,a in runs])
    table(["Run","GET p99.9 ms","Median second p99 µs","Most misses in second","Misses in that second",
           "Misses in top five seconds","Share of misses"],
          [(i,f'{r["GET"]["p999_ns"]/1e6:.3f}',f'{mid/1e3:.1f}',sec,peak,five,f'{five/max(1,total):.2%}')
           for i,_,_,r,_,_,_ in runs for mid,sec,peak,five,total in [concentration(r["windows"])]])
    table(["Run","During cleaning","Incoming during SET","Queued during SET","Scanned during cleaning",
           "Passed head during cleaning","Scanned during SET","Passed head during SET"],
          [(i,*(a[k] for k in ("resumed_gets","before_clean_gets","queued_commit_gets",
                              "maintenance_checks","maintenance_gets","independent_checks","independent_gets")))
           for i,label,watch,r,late,missed,a in runs if label=="advance"])
    table(["Run","GET reads","Overwrite probes","Cleaner commits","Pages copied",
           "Target read ops","Target MiB written","Flushes","Verified on restart"],
          [(i,*(sum(s[k] for s in r["owners"]) for k in
                ("async_gets","probe_reads","ring_async_commits","ring_relocated_pages")),
            sum(r["device"]["num_read_ops"]),f'{sum(r["device"]["bytes_written"])/2**20:.2f}',
            sum(s["nvme_flush_commands"] for s in r["owners"]), r["checked"])
           for i,_,_,r,_,_,_ in runs])
    table(["Run","Requests","Queue s","Cleaner load","Drain","Stage","Cleaner commit",
           "Foreground SET","Probe","Other"],
          [(i,name,f'{c["queue"]/SECOND:.3f}',*(f'{c[k]/max(1,c["queue"]):.2%}' for k in STAGES))
           for i,_,m,_ in traced for key,name in (("get","GET"),("short","GET in band"),("put","SET"))
           for c in [m[key]]])
    table(["Run","Requests","Count","Queue ≥250 µs","Cleaning","Foreground SET","Probe","Other"],
          [(i,name,*(m[key][k] for k in ("n","late","clean_late","commit_late","probe_late","other_late")))
           for i,_,m,_ in traced for key,name in (("get","GET"),("short","GET in band"),("put","SET"))])
    table(["Run","Threshold","Observed","No cleaning","No cleaner commit","No foreground SET",
           "No probe","No other","No queue"],
          [(i,name,g[field],*(m["replay"][k+suffix] for k in REPLAY[:6]))
           for i,_,m,g in traced for suffix,name,field in (("","250 µs","late"),("_long","47.186 ms","long"))])
    table(["Run","Threshold","Observed","No GET queue","No SET queue",
           "No GET wait during cleaning","No SET wait during cleaning"],
          [(i,name,g[field],*(m["replay"][k+suffix] for k in REPLAY[6:]))
           for i,_,m,g in traced for suffix,name,field in (("","250 µs","late"),("_long","47.186 ms","long"))])


def bundle(src, dest):
    dest.mkdir()
    for i,(_,watched) in enumerate(ORDER,1):
        name = f"protect-queue-{i}"
        source, folder = src/name,dest/name
        if watched:
            pack(source,folder,RATE,observer=Observer(source/"watch"))
        else:
            folder.mkdir()
            for key in ("client","result"):
                shutil.copyfile(source/key,folder/key)
        print(f"Packed {name}",file=sys.stderr,flush=True)
    report(dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pack", type=Path, nargs=2, metavar=("INPUT","OUTPUT"))
    args = parser.parse_args()
    if args.pack:
        bundle(*args.pack)
    else:
        report()
