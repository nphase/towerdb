# SPDX-License-Identifier: BUSL-1.1
"""Measure submission time, barriers and GET deadlines at two inline write limits."""
import argparse
from collections import defaultdict
from pathlib import Path
import shutil

from capsule_trial import ORDER
from commit_report import ARCHIVE as TIMING, TARGET, pack, summarize
from compact_report import check, table
from pcie_tail import bin_floor
from pulse_report import SECOND, THRESHOLD, classify
from versioned_pulse import load
from versioned_soak_report import fields

ARCHIVE = TIMING.parent/"capsule-timing"


def trials():
    for group,sequence,seconds in (("pilot",ORDER[2:4],5),("full",ORDER,60)):
        for i,(size,timed) in enumerate(sequence,1):
            yield f"{group}/{i}",size,timed,seconds


def transfer(size,meta,stages):
    # The target checked every SGL against the transfer size. The high
    # and low halves of its extra counter cover overlapping populations.
    check(meta["capsule"]==size and size in (4096,16384),"different capsule size")
    inline = three = 0
    for owner in meta["owners"]:
        n = owner["stats"][0][0]
        sent,pages = owner["inline_data"],owner["three_pages"]
        check(type(sent) is int and type(pages) is int and 0 < pages <= n and 0 <= sent <= n and
              (sent>=pages if size==16384 else sent+pages<=n),"inconsistent in-capsule counts")
        inline += sent
        three += pages
    stats = stages[0]
    count,total,maximum = stats[:3]
    dist = meta["transfer"]
    mid,high,peak,late = (dist[k] for k in ("p50","p99","peak","late"))
    check(all(type(v) is int for v in (mid,high,peak,late)) and
          0 <= mid <= high <= peak <= maximum and 0 <= late <= stats[3] and
          (mid>=TARGET)==(late*2>count) and (high>=TARGET)==(late*100>count) and
          (peak>=TARGET)==bool(late) and late*TARGET <= stats[7] <= total,
          "invalid data submission distribution")
    median,tail = (count-1)//2,(count*99-1)//100
    lower = (tail-median)*mid+(count-1-tail)*high+peak
    upper = (median+1)*mid+(tail-median)*high+(count-1-tail)*peak
    check(lower<=stats[7]<=upper,"submission ranks do not fit total")
    return inline,three,mid,high,late


def prior_bound(p99,exchanges):
    # Every exchange reaching the recording threshold is retained.
    # Each older exchange in a continuous queue can contribute at most
    # its duration after the lane is free and its own arrival is due.
    cost = max([THRESHOLD-1]+[end-start for _,start,_,end,*_ in exchanges])
    wait = max(0,bin_floor(p99)-cost)
    return cost,wait,(wait+cost-1)//cost


def burst(folder,name,backlog):
    with (folder/"client").open() as f:
        plan = fields(next(f).split())
        rows = [fields(next(f).split()[1:]) for _ in range(plan["seconds"])]
    peak = max(range(len(rows)),key=lambda i: rows[i]["backlog"])
    check(rows[peak]["backlog"]==backlog,"peak backlog changed")
    samples = []
    for i in range(max(0,peak-5),min(peak+5,len(rows))):
        w = rows[i]
        n = plan["rate"]+(rows[i-1]["backlog"] if i else 0)-w["backlog"]
        check(n>=0,"negative completions")
        samples.append((name,i+1,n,w["backlog"],w["late"],f'{w["p99_ns"]/1e6:.3f}',
                        f'{w["rtt_p99_ns"]/1e6:.3f}'))
    table(["Run","Second","Completed","End backlog","Late GETs","GET p99 ms","Reply p99 ms"],samples)


def trial(folder,size,timed,seconds):
    if timed:
        row,data,meta,stages,_,_,_,trace = summarize(folder,seconds,False)
        inline,three,mid,high,late = transfer(size,meta,stages)
        s = stages[0]
        details = (s[0],three,inline,f"{mid/1000:.2f}",f"{high/1000:.2f}",
                   f"{s[7]/s[0]/1000:.2f}",late,f"{s[1]/s[0]/1000:.2f}",s[3])
    else:
        row,data,_,_,trace = load(folder,seconds)
        details = None
    check(("writes" in row)==timed and row["transport"]==dict(in_capsule_data_size=size,
          io_unit_size=131072,max_io_size=131072,max_queue_depth=128),"different transport or timing")
    identity = tuple(row[k] for k in ("server_binary","target_binary","client_binary"))
    check(all(len(bytes.fromhex(h))==32 for h in identity),"invalid binary identity")
    deadlines = data["deadlines"]
    free = data["no_prior_wait"]
    split = free["late_gets"]
    reads = deadlines["gets"]
    sets = data["commands"]-reads
    checks = (reads,sets,data["digest"],data["history"]["updated_gets"])
    service = (f'{data["get_p99_ns"]/1000:.1f}',f'{deadlines["set_p99_ns"]/1000:.1f}',
               deadlines["late"],free["late_lower"],deadlines["missed_seconds"],data["peak_backlog"])
    counts = dict(gets=reads,sets=sets,late=deadlines["late"],prior=deadlines["late"]-free["late_lower"],
                  remaining=free["late_lower"],reply=split["rtt_only"]+split["both"],
                  flushes=sum(o["nvme_flush_commands"] for o in row["owners"]),
                  cold=row["checked"],slow=data["watch"]["exchanges"]-data["watch"]["get_exchanges"])
    joint = classify(dict(seconds=seconds,clients=16),trace)[2]
    gaps = (f'{trace["phase_ns"]/1e9:.3f}',f'{sum(b-a for a,b in joint)/1e6:.3f}',
            deadlines["worst_second"],deadlines["most_late_gets"],data["watch"]["late_followers"])
    bound = prior_bound(data["get_p99_ns"],trace["exchanges"])
    return identity,checks,service,details,counts,gaps,bound


def report(root=ARCHIVE):
    identities,history = {},{}
    clients,commands,gaps,bounds = [],[],[],[]
    peak = (-1,"")
    groups = defaultdict(list)
    for name,size,timed,seconds in trials():
        identity,checks,service,details,counts,progress,bound = trial(root/name,size,timed,seconds)
        check(identity==identities.setdefault(timed,identity),"binary changed within comparison")
        check(checks==history.setdefault(seconds,checks),"different schedule or cold ledger")
        clients.append((name,size//1024,"yes" if timed else "no",*service))
        if timed:
            commands.append((name,size//1024,*details))
        if seconds==60:
            groups[timed,size].append(counts)
            gaps.append((name,size//1024,*progress))
            peak = max(peak,(service[-1],name))
            cost,wait,n = bound
            bounds.append((name,f'{cost/1e6:.3f}',f'{wait/1e6:.3f}',n))
    check(all(a!=b for a,b in zip(identities[False],identities[True],strict=True)),
          "plain and timed binaries must differ")
    table(["Run","KiB","Timed","GET p99 µs","SET p99 µs","Late GETs","Still late",
           "Missed seconds","Peak backlog"],clients)
    table(["Run","KiB","Data writes","12 KiB","Inline","To target p50 µs","p99 µs","Mean µs",
           "≥250 µs","Callback mean µs","Callback ≥250 µs"],commands)
    pooled = []
    for (timed,size),pair in sorted(groups.items()):
        check(len(pair)==2,"missing repeat")
        totals = [sum(c[k] for c in pair) for k in
                  ("gets","sets","late","prior","remaining","reply","slow","flushes","cold")]
        pooled.append(("yes" if timed else "no",size//1024,*totals))
    table(["Timed","KiB","GETs","SETs","Late","Prior wait","Still late","Reply ≥250 µs",
           "Slow SETs","Flushes","Cold checks"],pooled)
    table(["Run","KiB","Start within minute, s","Joint gaps ms","Worst second",
           "Late that second","Late after slow exchanges"],gaps)
    table(["Run","Exchange upper bound ms","Prior wait floor ms","Earlier exchanges at least"],bounds)
    burst(root/peak[1],peak[1],peak[0])


def archive(src,dest):
    dest.mkdir()
    for name,_,timed,seconds in trials():
        output = dest/name
        output.parent.mkdir(exist_ok=True)
        if timed:
            pack(src/name,output,seconds,False)
        else:
            shutil.copytree(src/name/"protect-pulse-1",output)
    report(dest)


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--pack",nargs=2,type=Path,metavar=("INPUT","OUTPUT"))
    cli.add_argument("--results",type=Path,default=ARCHIVE)
    args = cli.parse_args()
    if args.pack:
        archive(*args.pack)
    else:
        report(args.results)
