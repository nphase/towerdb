# SPDX-License-Identifier: BUSL-1.1
"""Audit two quiet TowerDB INFO captures from the same process."""
import argparse
import json
from pathlib import Path

KINDS = ("read","data","descriptor","flush")
FIELDS = ("commands","late","late_gap","slow","slow_gap","total_ns","max_ns","pending","oldest_ns")
PARTS = ("submit_ns","outside_ns","prior_polls_ns","final_poll_ns")
HALVES = ("slow_submit_half","slow_outside_half","slow_prior_half","slow_final_half")
EXTRA = {prefix+k for prefix in ("","slow_") for k in (*PARTS,"checks")}|set(HALVES)|{
    "untimed","consumed","handoff_ns","handoff_max_ns","handoff_slow","handoff_late"}
LATE,SLOW = 250_000,5_000_000


def check(ok,message):
    if not ok:
        raise ValueError(message)


def difference(a,b):
    """Both endpoints must be quiescent. Maxima can cover the preceding interval."""
    for point in (a,b):
        check(set(point)==set(FIELDS)|EXTRA and all(type(n) is int and n>=0 for n in point.values()) and
              not (point["pending"] or point["oldest_ns"] or point["untimed"]) and
              point["commands"]==point["consumed"] and
              sum(point[k] for k in PARTS)==point["total_ns"],"incomplete command snapshot")
    d = {k:v-a[k] for k,v in b.items()}
    check(min(d.values())>=0,"decreasing counter")
    n,late,slow = d["commands"],d["late"],d["slow"]
    check(0<=d["slow_gap"]<=d["late_gap"]<=late<=n and
          0<=slow-d["slow_gap"]<=late-d["late_gap"] and
          0<=slow<=n and slow<=d["slow_checks"]<=d["checks"]-(n-slow) and
          (n or not d["checks"]) and (slow or not d["slow_checks"]),
          "inconsistent check counts")
    check(sum(d[k] for k in HALVES)<=slow and d["slow_outside_half"]<=d["slow_gap"],
          "overlapping or impossible majority intervals")
    for part,half in zip(PARTS,HALVES,strict=True):
        check((SLOW//2+1)*d[half]<=d["slow_"+part]<=d[part],"invalid phase totals")
    delayed = sum(d["slow_"+k] for k in PARTS)
    check(slow*SLOW<=delayed<=slow*b["max_ns"] and
          (late-slow)*LATE<=d["total_ns"]-delayed<=(late-slow)*(SLOW-1)+(n-late)*(LATE-1),
          "invalid slow duration")
    for prefix,total in (("","total_ns"),("handoff_","handoff_ns")):
        top = prefix+"max_ns"
        l,s = d[prefix+"late"],d[prefix+"slow"]
        check(0<=s<=l<=n and (l-s)*LATE+s*SLOW<=d[total]<=n*b[top] and
              (b[top]>=LATE)==bool(b[prefix+"late"]) and (b[top]>=SLOW)==bool(b[prefix+"slow"]) and
              d[total]<=(n-l)*(LATE-1)+(l-s)*(SLOW-1)+s*b[top],"invalid duration or handoff")
        if d[top]:
            check(b[top]<=d[total] and (b[top]<LATE or l) and (b[top]<SLOW or s),"missing maximum")
        del d[top]
    return d


def parse(text):
    fields = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        k,sep,v = line.partition(":")
        check(sep and k not in fields,"invalid or duplicate INFO field")
        if k in ("shards","nvme_stats","nvme_poll_stats","read_depth","seastar") or (
                k.startswith(("nvme_","reactor_")) and any("nvme_"+op+"_" in k for op in KINDS)):
            check(v.isascii() and v.isdigit(),"invalid counter "+k)
            fields[k] = int(v)
        else:
            fields[k] = v
    check(fields.get("nvme_stats")==fields.get("nvme_poll_stats")==1 and
          fields.get("durability")=="durable" and 1<=fields.get("shards",0)<=64,
          "expected INFO from a durable TowerDB reactor with --nvme-poll-stats")
    return fields


def compare(before,after):
    for k in ("towerdb_version","shards","seastar","read_depth","pages_per_shard","key_limit_per_shard"):
        check(before.get(k)==after.get(k),"configuration changed between samples")
    count = before["shards"]
    result = []
    for owner in range(count):
        prefix = f"reactor_{owner}_nvme_" if count>1 else "nvme_"
        for kind in KINDS:
            tag = prefix+kind+"_"
            try:
                d = difference(*({k[len(tag):]:n for k,n in sample.items() if k.startswith(tag)}
                                 for sample in (before,after)))
            except ValueError as error:
                raise ValueError(f"owner {owner} {kind} {error}") from error
            result.append(dict(owner=owner,kind=kind,**d))
    return result


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("before",type=Path,help="raw INFO captured before traffic")
    cli.add_argument("after",type=Path,help="raw INFO after the workload and cleanup drain")
    cli.add_argument("--json",action="store_true",help="emit command deltas and timing sums in nanoseconds")
    args = cli.parse_args()
    try:
        results = compare(*(parse(path.read_text()) for path in (args.before,args.after)))
    except (OSError,ValueError) as error:
        cli.error(str(error))
    if args.json:
        print(json.dumps(results,sort_keys=True,indent=2))
        return
    print("owner kind commands mean_us slow submit_majority outside_majority prior_majority final_majority "
          "no_majority handoff_late handoff_slow")
    for d in results:
        n = d["commands"]
        average = f'{d["total_ns"]/n/1000:.2f}' if n else "-"
        counts = [d[k] for k in HALVES]
        print(d["owner"],d["kind"],n,average,d["slow"],*counts,d["slow"]-sum(counts),
              d["handoff_late"],d["handoff_slow"])


if __name__=="__main__":
    main()
