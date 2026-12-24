# SPDX-License-Identifier: BUSL-1.1
"""Follow one isolated serial exchange through the next free arrival on its lane."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from pipe_timing import offsets
from cycle_ledger import requests, layout
from durable_report import check
from pcie_trace import REQUEST, durations

FLOOR = 47_185_920


def capture(row,folder):
    client = (folder/"client").read_bytes()
    raw = (folder/"requests.bin").read_bytes()
    check(folder.name == row["case"] and sha256(client).hexdigest() == row["log"] and
          sha256(raw).hexdigest() == row["joined"]["trace"],"different source recordings")
    order = offsets(raw,row["LOAD"]["completed"])
    lines = [v for v in client.splitlines() if v.startswith(b"CLIENT ")]
    check(len(lines) == len(order),"client rows missing")

    def item(i):
        _,lane,seq,op,due,sent,end = lines[i].split()
        sample = REQUEST.unpack_from(raw,order[i])
        check((int(lane),int(seq),op) == (sample[0],sample[1],b"GET" if sample[2]==1 else b"SET"),
              "server command mismatch")
        return [i,int(due),int(sent),int(end),*sample]

    target = row["GET"]["max_ns"]
    check(target >= FLOOR and not row["plan"].get("pipeline_depth"),"need an extreme serial GET")
    peaks = []
    for j,line in enumerate(lines):
        _,due,_,end = line.rsplit(b" ",3)
        if b" GET " in line and int(end)-int(due) == target:
            peaks.append(j)
    check(len(peaks) == 1,"need a unique longest GET")
    peak = peaks[0]
    check(peak >= 20,"need preceding reply")
    events = [item(peak-20),item(peak)]
    for j in range(peak+20,len(lines),20):
        previous = events[-1][3]
        events.append(item(j))
        if events[-1][1] >= previous:
            break
    # Include only timing data for other connections. Require entire
    # exchanges to fit inside this request's client-side RTT.
    left,right = events[1][2:4]
    concurrent = []
    for j,line in enumerate(lines):
        sent,end = map(int,line.rsplit(b" ",2)[1:])
        if j%20 != peak%20 and left <= sent <= end <= right:
            concurrent.append([j,sent,end])
    return dict(case=row["case"],log=row["log"],trace=row["joined"]["trace"],
                events=events,concurrent=concurrent)


def analyze(row,excerpt):
    p = row["plan"]
    check(not p.get("pipeline_depth") and p["clients"] == 20 and p["poll_workers"] == 2 and
          excerpt["case"] == row["case"] and excerpt["log"] == row["log"] and
          excerpt["trace"] == row["joined"]["trace"],"wrong trial")
    events = excerpt["events"]
    count = row["LOAD"]["completed"]
    check(len(events) >= 4 and 0 <= events[0][0] < events[-1][0] < count,"incomplete chain")
    base = events[0][0]
    owners = layout(p["keys"])
    plan = {i:v for i,v in enumerate(requests(p["keys"],events[-1][0]+1))
            if i >= base and (i-base)%20 == 0}
    previous = previous_ready = 0
    reads = writes = blocked = ahead = 0
    pending = []
    for i,(j,due,sent,end,*s) in enumerate(events):
        check(j == base+i*20 and due == j*10**9//p["rate"] and
              max(due,previous) <= sent <= end, "serial clock order")
        key,put = plan[j]
        check(s[:5] == [j%20+1,j//20,1+put,row["joined"]["origins"][j%20],owners[key]]
              and s[5] >= previous_ready, "server command or order")
        durations(s)
        if i:
            check((due >= previous) == (i in (1,len(events)-1)), "broken busy interval")
            pending = [v for v in pending if v > due]
            ahead = max(ahead,len(pending))
            if end-due >= FLOOR:
                reads += not put
                writes += put
                blocked += previous-due >= FLOOR
            pending.append(end)
        previous,previous_ready = end,s[11]
    _,_,_,prev_end,*prev = events[0]
    slot,due,sent,end,*sample = events[1]
    check(sample[2] == 1 and end-due == row["GET"]["max_ns"] >= FLOOR and
          ahead <= row["GET_AHEAD"]["max"],"wrong peak or depth")
    spans = durations(sample)
    # The preceding admission must precede receipt of the preceding
    # reply. Subtract elapsed durations only, never the clock epochs.
    gap = end-prev_end
    through_send = sample[12]-prev[5]
    others = excerpt["concurrent"]
    prior = [-1]*20
    last = -1
    for j,a,b in others:
        check(last < j < count and j%20 != slot%20 and
              max(j*10**9//p["rate"],sent,prior[j%20]) <= a <= b <= end,"bad concurrent exchange")
        prior[j%20] = b
        last = j
    return dict(slot=slot,lane=slot%20+1,seq=slot//20,at_ns=due,dispatch_ns=sent-due,rtt_ns=end-sent,
                server_ns=sum(spans),read_ns=spans[5],outside_ns=end-sent-sum(spans),
                receipt_gap_ns=gap,through_send_ns=through_send,after_send_lower_ns=gap-through_send,
                max_ahead=ahead,reads=reads,writes=writes,blocked=blocked,
                other_connections=sum(t >= 0 for t in prior),concurrent=len(others),
                same_worker=sum(j%2 == slot%2 for j,_,_ in others))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results",type=Path)
    cli.add_argument("excerpt",type=Path)
    cli.add_argument("--capture",type=Path)
    args = cli.parse_args()
    rows = list(map(json.loads,args.results.read_text().splitlines()))
    if args.capture:
        row, = [r for r in rows if r["case"] == args.capture.name]
        data = capture(row,args.capture)
    else:
        data = json.loads(args.excerpt.read_text())
        row, = [r for r in rows if r["case"] == data["case"]]
    result = analyze(row,data)
    if args.capture:
        with args.excerpt.open("x") as out:
            print(json.dumps(data,separators=(",",":")),file=out)
    print(json.dumps(result,sort_keys=True))
