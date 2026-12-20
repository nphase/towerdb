# SPDX-License-Identifier: BUSL-1.1
"""Replay every inbox handoff ahead of the long GET waits from the ten archived SSD traces."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

import commit_chain
from cycle_ledger import key_id, layout
from durable_report import check
from lane_replay import Lane
from pcie_trace import REQUEST
from slow_chain import PERIOD

LIMIT = commit_chain.LIMITS[-1]


def sources():
    path = commit_chain.RESULTS/"gce-commit-chain.jsonl"
    for row,ref in zip(map(json.loads,path.read_text().splitlines()),commit_chain.references(),strict=True):
        commit_chain.verify(row,ref)
        yield row


def selected(row):
    return sorted({s for slot, head, *_ in row["longest"] for s in range(head,slot,20)})


def collect(path, row):
    raw = (path/"requests.bin").read_bytes()
    client = (path/"client").read_bytes()
    check(sha256(raw).hexdigest() == row["trace_sha256"] and
          sha256(client).hexdigest() == row["client_sha256"], "wrong input files")
    need = set(selected(row))
    events = {}
    counts = [0,0,0]
    for x in REQUEST.iter_unpack(raw):
        slot = 20*x[1]+x[0]-1
        ns = x[16]-x[15]
        counts[0] += 1
        counts[1] += x[3] != x[4]
        counts[2] = max(counts[2],ns)
        if slot in need:
            check(slot not in events, "duplicate server record")
            events[slot] = [slot,x[3],x[4],ns]
    if need:
        lines = (line for line in client.splitlines() if line.startswith(b"CLIENT "))
        for j,line in enumerate(lines):
            if j in need:
                _,lane,seq,_,scheduled,start,end = line.split()
                check((int(seq)*20+int(lane)-1,int(scheduled)) == (j,j*PERIOD), "client order")
                events[j].extend([int(start),int(end)])
    return dict(case=row["case"],server=row["trace_sha256"],client=row["client_sha256"],
                counts=counts,events=[events[j] for j in sorted(need)])


def replay(data, row):
    check((data["case"],data["server"],data["client"]) ==
          (row["case"],row["trace_sha256"],row["client_sha256"]), "different source")
    n,forwarded,maximum = data["counts"]
    check(n == 960000 and 0 < forwarded <= n and maximum > 0, "missing trace")
    events = {}
    routes = {}
    for j,e in zip(selected(row),data["events"],strict=True):
        slot,origin,owner,ns,sent,end = e
        check(j == slot and routes.setdefault(slot%20,origin) == origin and 0 <= origin < 4
              and layout(58000)[key_id(slot,58000)] == owner and 0 <= ns <= min(end-sent,maximum)
              and (origin != owner or ns == 0), "invalid handoff")
        events[j] = ns,sent,end
    results = []
    for slot,head,kind,wait,*_ in row["longest"]:
        lane = Lane(("observed","instant","generous"))
        worst = 0
        for j in range(head,slot,20):
            ns,sent,end = events[j]
            worst = max(worst,ns)
            # Favor the handoff explanation by allowing 5% longer server
            # durations in client time. Keep all other exchange costs fixed.
            cut = min(end-sent,(ns*105+99)//100)
            delays = lane.advance_by(j*PERIOD,sent,end,(0,ns,cut))
            check((j == head) == (delays[0][1] == 0), "different queue start")
        original,instant,generous = [max(0,t-slot*PERIOD) for t in lane.ready]
        check(original == wait and generous <= instant <= wait, "queue replay mismatch")
        results.append([slot,head,kind,wait,events[head][0],worst,instant,generous])
    return results


def table(rows):
    yield "| Run | Long waits | Longest inbox in run µs | Max at queue start µs | Max before GET µs | Still ≥5 ms |"
    yield "|---:|---:|---:|---:|---:|---:|"
    for i,(row,ref) in enumerate(zip(rows,sources(),strict=True),5):
        cases = replay(row,ref)
        head,prior,remain = "—","—","—"
        if cases:
            head,prior = (f"{max(v[k] for v in cases)/1000:,.3f}" for k in (4,5))
            remain = sum(v[-1] >= LIMIT for v in cases)
        yield f"| {i} | {len(cases)} | {row['counts'][2]/1000:,.3f} | {head} | {prior} | {remain} |"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect",nargs="+",type=Path)
    source.add_argument("--results",type=Path)
    args = cli.parse_args()
    if args.collect:
        for ref in sources():
            path, = (d/ref["case"] for d in args.collect if (d/ref["case"]).is_dir())
            data = collect(path,ref)
            replay(data,ref)
            print(json.dumps(data,separators=(",",":")),flush=True)
    else:
        print("\n".join(table(map(json.loads,args.results.read_text().splitlines()))))
