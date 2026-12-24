# SPDX-License-Identifier: BUSL-1.1
"""Validate the mTLS control runs separately from mixed SSD traffic."""
import argparse
import json
from pathlib import Path
import re

from durable_report import check
from pipe_ping import ORDER, SECONDS
from wire_hosts import same_pair


def fields(line,tag):
    label,*items = line.split()
    check(label == tag and all(re.fullmatch(r"[a-z0-9_]+=[0-9]+",s) for s in items),
          "unexpected control output")
    result = {k:int(v) for k,v in (s.split("=") for s in items)}
    check(len(result) == len(items),"duplicate field")
    return result


def parse(row,index):
    rate,width,remote = ORDER[index-1]
    check((row["trial"],row["rate"],row["width"],row["remote"]) == (index,rate,width,remote)
          and all(re.fullmatch("[0-9a-f]{64}",row[k]) for k in ("binary","server_binary")),
          "wrong control trial")
    plan,load,wait,samples,sums = row["output"].splitlines()
    op = "GET" if width else "PING"
    parameters = fields(plan,op.lower()+"_only=1")
    check(parameters == dict(keys=128 if width else 0,value_bytes=width,clients=20,
                             rate=rate,seconds=SECONDS,poll_workers=2),"different workload")
    n = rate*SECONDS
    a = fields(load,"LOAD")
    b = fields(wait,"DISPATCH")
    c = fields(samples,op)
    d = fields(sums,op+"_SUM")
    check(a["completed"] == c["samples"] == n and a["in_window"] <= n and
          (a["in_window"] == n) == (a["drain_ns"] == 0) and not b["after_set"]
          and b["after_get"] <= n-20 and b["blocked_ns"]+b["other_ns"] == d["dispatch_ns"]
          and d["dispatch_ns"]+d["rtt_ns"] == d["elapsed_ns"] <= n*c["max_ns"]
          and c["rtt_p99_ns"] <= c["p99_ns"] and c["dispatch_p99_ns"] <= c["p99_ns"]
          and 0 < c["p50_ns"] <= c["p99_ns"] <= c["p999_ns"] <= c["p9999_ns"] <= c["max_ns"],
          "inconsistent control results")
    return {**c,**d,**a}


def verify(rows):
    check(len(rows) == len(ORDER) and len({r["server_binary"] for r in rows}) == 1 and
          all(len({r["binary"] for r in rows if r["remote"] == mode}) == 1 for mode in (0,1)),
          "incomplete controls or binary changed")
    same_pair(rows,required=True)
    return [parse(row,i) for i,row in enumerate(rows,1)]


def table(rows):
    results = verify(rows)
    print("| Operation | Rate/s | Client | Scheduled p99 µs | RTT p99 µs | Mean RTT µs |")
    print("|---|---:|---|---:|---:|---:|")
    for (rate,width,remote),r in zip(ORDER[:8],results[:8],strict=True):
        i = ORDER.index((rate,width,remote))
        a,b = r,results[-1-i]
        op = f"GET {width//1024} KiB" if width else "PING"
        def pair(k,scale):
            return f"{a[k]/scale:,.1f} / {b[k]/scale:,.1f}"
        print(f"| {op} | {rate:,} | {'Remote' if remote else 'Local'} | "
              f"{pair('p99_ns',1000)} | {pair('rtt_p99_ns',1000)} | "
              f"{pair('rtt_ns',r['samples']*1000)} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source",type=Path)
    table(list(map(json.loads,cli.parse_args().source.read_text().splitlines())))
