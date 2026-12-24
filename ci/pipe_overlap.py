# SPDX-License-Identifier: BUSL-1.1
"""Check how much GET queueing coincided with foreground publication."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from pipe_timing import CAPS, TARGET, offsets, read_caps
from durable_report import check
from pcie_queue import charge, publication_groups, union
from pcie_trace import REQUEST


def selected(row):
    return row["plan"]["rate"] == 16000 and "joined" in row


def activity(raw,start,end):
    owners = [[] for _ in range(4)]
    for sample in REQUEST.iter_unpack(raw):
        if sample[2] == 2 and sample[start]:
            owners[sample[4]].append((sample[start],sample[end]))
    spans = list(map(union,owners))
    return [(v,[b for _,b in v]) for v in spans]


def collect(row,path):
    trace = row["joined"]
    raw = (path/"requests.bin").read_bytes()
    client = (path/"client").read_bytes()
    check(path.name == row["case"] and selected(row) and sha256(raw).hexdigest() == trace["trace"] and
          sha256(client).hexdigest() == row["log"],"different source records")
    count = row["LOAD"]["completed"]
    order = offsets(raw,count)
    groups = publication_groups(raw)
    probes = activity(raw,13,14)
    writes = activity(raw,6,11)
    ends = [[p[-1] for p in group] for group in groups]
    result = dict(case=row["case"],trace=trace["trace"],log=row["log"],commits=list(map(len,groups)),
                  queue_ns=0,stages_ns=[0]*4,reads=0,any_overlap=0,late_after_read=0,
                  still_overlapping=0,without_queue=0,without_both=0,probe_ns=0,write_ns=0,
                  without_read_probe=0,without_read_write=0)
    thresholds = []
    lines = (s for s in client.splitlines() if s.startswith(b"CLIENT "))
    for j,line in zip(range(count),lines,strict=True):
        _,lane,seq,op,due,_,finish = line.split()
        if op == b"SET":
            continue
        s = REQUEST.unpack_from(raw,order[j])
        check(op == b"GET" and s[:3] == (int(lane),int(seq),1),"wrong lane or command")
        elapsed = int(finish)-int(due)
        begin,end = s[16] or s[5],s[6]
        owner,read = s[4],s[8]-s[7]
        spans = [0]*4
        charge(spans,groups[owner],ends[owner],begin,end)
        overlap,queue = sum(spans),end-begin
        probe,write = [0],[0]
        charge(probe,*probes[owner],begin,end)
        charge(write,*writes[owner],begin,end)
        check(0 <= max(probe[0],overlap) <= write[0] <= queue and read >= 0,"queue interval mismatch")
        result["probe_ns"] += probe[0]
        result["write_ns"] += write[0]
        result["without_read_probe"] += elapsed-read-probe[0] >= TARGET
        result["without_read_write"] += elapsed-read-write[0] >= TARGET
        result["reads"] += 1
        result["queue_ns"] += queue
        if overlap:
            result["any_overlap"] += 1
            for k,v in enumerate(spans):
                result["stages_ns"][k] += v
        if elapsed-read >= TARGET:
            result["late_after_read"] += 1
            result["still_overlapping"] += overlap > 0
        result["without_queue"] += elapsed-queue >= TARGET
        result["without_both"] += elapsed-read-queue >= TARGET
        if elapsed-overlap >= TARGET:
            thresholds.append(TARGET-(elapsed-overlap)+read)
    result.update(without_overlap=len(thresholds),caps=read_caps(result["reads"],thresholds))
    verify(row,result)
    return result


def verify(row,x):
    t = row["joined"]
    expected = [e["writes"]-o["joined_sets"] for e,o in
                zip(row["model"],row["info"]["owners"],strict=True)]
    groups = t["free"]+[t["busy"]]
    observed = sum(g["late"] for g in groups)
    check(selected(row) and (x["case"],x["trace"],x["log"]) == (row["case"],t["trace"],row["log"])
          and x["commits"] == expected and x["reads"] == row["GET"]["samples"]
          and x["queue_ns"] == sum(g["times"]["queue"][0] for g in groups)
          and len(x["stages_ns"]) == 4 and min(x["stages_ns"]) >= 0
          and 0 <= x["probe_ns"] <= x["write_ns"] <= x["queue_ns"]
          and sum(x["stages_ns"]) <= x["write_ns"],"different publication or queue totals")
    late,cap = x["caps"]["late"],x["caps"]["max_ns"]
    budget = x["reads"]//100
    check(0 <= x["still_overlapping"] <= x["late_after_read"] == t["caps"]["late"][0]
          and x["without_both"] <= x["without_read_write"] <= x["without_read_probe"] <= x["late_after_read"]
          and x["without_read_write"] <= late[0]
          and 0 <= x["without_both"] <= x["without_queue"] <= x["without_overlap"] <= observed
          and x["without_both"] <= late[0] <= late[-1] <= x["without_overlap"]
          and observed-x["without_overlap"] <= x["any_overlap"] <= x["reads"]
          and x["late_after_read"]-late[0] <= x["still_overlapping"] <= x["any_overlap"]
          and late == sorted(late) and all(a <= b for a,b in zip(late,t["caps"]["late"],strict=True))
          and (cap is None) == (x["without_overlap"] <= budget)
          and (cap is None or type(cap) is int and -1 <= cap < TARGET)
          and all((n <= budget) == (cap is None or c <= cap) for c,n in zip(CAPS,late,strict=True)),
          "inconsistent queue sensitivity")


def table(rows,results):
    print("| Trial | Publication | Probe | Full SET | Read only | Read and publication | "
          "Read and probe | Read and full SET | Read and whole queue |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row,x in zip(filter(selected,rows),results,strict=True):
        verify(row,x)
        scale = 100/x["queue_ns"]
        print(f"| {row['pipeline_trial']} | {scale*sum(x['stages_ns']):.1f}% | "
              f"{scale*x['probe_ns']:.1f}% | {scale*x['write_ns']:.1f}% | {x['late_after_read']:,} | "
              f"{x['caps']['late'][0]:,} | {x['without_read_probe']:,} | "
              f"{x['without_read_write']:,} | {x['without_both']:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("comparison",type=Path)
    cli.add_argument("results",type=Path)
    cli.add_argument("--collect",type=Path)
    args = cli.parse_args()
    rows = list(map(json.loads,args.comparison.read_text().splitlines()))
    if args.collect:
        data = [collect(r,args.collect/r["case"]) for r in rows if selected(r)]
        with args.results.open("x") as out:
            for x in data:
                print(json.dumps(x,separators=(",",":")),file=out)
    else:
        data = list(map(json.loads,args.results.read_text().splitlines()))
    table(rows,data)
