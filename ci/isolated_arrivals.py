# SPDX-License-Identifier: BUSL-1.1
"""Follow a serial GET back to the first exchange on its continuously busy connection."""
import argparse
from array import array
from hashlib import sha256
import json
from pathlib import Path

from pipe_timing import offsets
from dispatch_report import percentile
from durable_report import check
from pcie_trace import REQUEST, durations
from pcie_wait import bin_floor, dispatch_bound
from qpair_clock import POLL, timing
from reply_gaps import Clocks


def summarize(w,gets,peak):
    # A GET's dispatch interval comprises the wait for the preceding reply
    # plus work after that slot was available. Never subtract an average.
    n = len(gets)
    check(n == w["gets"] > 0 and not w["refused"],"invalid GET window")
    elapsed,dispatch,rtt,prior = map(sorted,zip(*gets,strict=True))
    residual = sorted(e-p for e,_,_,p in gets)
    check(percentile(elapsed,9900) == w["p99_ns"] and elapsed[-1] == w["max_ns"] and
          percentile(dispatch,9900) == w["dispatch_p99_ns"] and
          percentile(rtt,9900) == w["rtt_p99_ns"] and
          sum(e >= 250000 for e in elapsed) == w["late"] and
          sum(prior) == w["blocked_ns"] and sum(dispatch)-sum(prior) == w["other_ns"],
          "client samples disagree with window")
    rank = n-1-n//100
    floor,_,budget,minimum = dispatch_bound(dict(w,samples=n),[w],13_000_000)
    waited = sum(p >= 13_000_000 for p in prior)
    check(waited >= minimum and prior[rank] >= floor-budget and
          residual[rank] <= w["rtt_p99_ns"]+budget,"wait outside histogram bounds")
    return dict(second=w["second"],p99_ns=elapsed[rank],prior_p99_ns=prior[rank],
                without_prior_p99_ns=residual[rank],waits_13ms=waited,peak=peak)


def analyze(row,client):
    plan = row["plan"]
    rate = plan["rate"]
    check(plan["clients"] == 20 and rate > 0 and rate%400 == 0 and
          plan["seconds"] == len(row["windows"]) and not plan.get("pipeline_depth") and
          plan["mixed_records"] == 1 and row["LOAD"]["completed"] == rate*plan["seconds"] and
          sha256(client).hexdigest() == row["log"],"expected complete serial recording")
    origins = [None]*20
    last = [0]*20
    lines = (s for s in client.splitlines() if s.startswith(b"CLIENT "))
    results = []
    for second,w in enumerate(row["windows"]):
        check(w["second"] == second+1 and w["gets"] == 17*rate//20 and
              w["sets"] == 3*rate//20,"wrong window order or mix")
        gets,peak = [],None
        for j in range(second*rate,(second+1)*rate):
            line = next(lines,None)
            check(line is not None,"short client log")
            _,connection,sequence,operation,a,b,c = line.split()
            due,sent,finish = map(int,(a,b,c))
            seq,i = divmod(j,20)
            put = (seq+i)%20 in (0,7,14)
            check((int(connection),int(sequence),operation,due) ==
                  (i+1,seq,b"SET" if put else b"GET",j*10**9//rate)
                  and max(last[i],due) <= sent <= finish,"bad arrival order")
            wait = max(0,last[i]-due)
            if not wait:
                origins[i] = [j,operation.decode(),due,sent,finish]
            if not put:
                gets.append((finish-due,sent-due,finish-sent,wait))
                if wait and (not peak or peak["prior_ns"] < wait):
                    peak = dict(lane=i+1,prior_ns=wait,first=origins[i],
                                get=[j,due,sent,finish],previous_finish_ns=last[i])
            last[i] = finish
        results.append(summarize(w,gets,peak))
    check(next(lines,None) is None,"extra client samples")
    return results


def upper(sent,ready,finish):
    # A reply must be ready before the client verifies it. Allow 5% rate
    # variation in either direction. Round an upper bound toward +infinity.
    delta = sent-ready
    return finish+delta+(5*abs(delta)+99)//100


def locate(results,client,raw,marks,*,observer=None):
    """Bound the first exchange of each selected queue on independent clocks."""
    n = len(raw)//REQUEST.size
    order = offsets(raw,n)
    check(len(marks) == n*POLL.size,"wrong poll count")
    columns = [array("Q") for _ in range(5)]
    lines = (s for s in client.splitlines() if s.startswith(b"CLIENT "))
    for place,line in zip(order,lines,strict=True):
        _,lane,seq,op,_,start,end = line.split()
        s = REQUEST.unpack_from(raw,place)
        check(s[:3] == (int(lane),int(seq),1 if op == b"GET" else 2),"arrival trace mismatch")
        durations(s)
        for column,t in zip(columns,(int(start),int(end),s[5],s[11],s[12]),strict=True):
            column.append(t)
    clocks = Clocks(columns,5)
    if observer is not None:
        observer(columns,clocks,results)
    for result in results:
        peak = result["peak"]
        if peak is None:
            continue
        slot,_,_,start,end = peak["first"]
        place = order[slot]
        s = REQUEST.unpack_from(raw,place)
        poll = POLL.unpack_from(marks,place//REQUEST.size*POLL.size)
        timing(s,poll)
        earliest = clocks.earliest(s[5])
        latest = clocks.latest(s[12])
        check(start <= earliest <= end and earliest <= latest,"inconsistent origin bounds")
        witness = None
        if end > latest:
            for j,(ready,done) in enumerate(zip(columns[3],columns[1],strict=True)):
                if upper(s[12],ready,done) == latest:
                    witness = [j,ready,done]
                    break
            check(witness,"no supporting completion")
        peak["server"] = dict(request=list(s),poll=list(poll),witness=witness,after_ns=max(0,end-latest))


def verify(row,record):
    plan = row["plan"]
    rate = plan["rate"]
    check(len(record) == len(row["windows"]),"wrong arrival windows")
    for x,w in zip(record,row["windows"],strict=True):
        floor,_,other,n = dispatch_bound(dict(w,samples=w["gets"]),[w],13_000_000)
        peak = x["peak"]
        check(x["second"] == w["second"] and
              bin_floor(w["p99_ns"]) <= x["p99_ns"] <= w["p99_ns"] and
              max(0,floor-other) <= x["prior_p99_ns"] <= min(w["dispatch_p99_ns"],x["p99_ns"]) and
              bin_floor(w["rtt_p99_ns"]) <= x["without_prior_p99_ns"] <=
              min(w["rtt_p99_ns"]+other,x["p99_ns"]) and
              n <= x["waits_13ms"] <= min(w["late"],w["blocked_ns"]//13_000_000) and
              bool(peak) == bool(w["blocked_ns"]),"invalid arrival summary")
        if not peak:
            check(x["prior_p99_ns"] == 0 and x["without_prior_p99_ns"] == x["p99_ns"],
                  "wait without predecessor")
            continue
        j,op,a,b,c = peak["first"]
        k,due,start,end = peak["get"]
        previous = peak["previous_finish_ns"]
        check(0 <= j < k and j%20 == k%20 == peak["lane"]-1 and
              k//rate+1 == w["second"] and (k%20+k//20)%20 not in (0,7,14) and
              op == ("SET" if (j%20+j//20)%20 in (0,7,14) else "GET") and
              a == j*10**9//rate <= b <= c <= previous <= start <= end and
              due == k*10**9//rate and c > (j+20)*10**9//rate and (k != j+20 or c == previous) and
              0 < peak["prior_ns"] == previous-due <= min(w["blocked_ns"],w["max_ns"]) and
              x["prior_p99_ns"] <= peak["prior_ns"] and
              bool(x["waits_13ms"]) == (peak["prior_ns"] >= 13_000_000) and
              ("server" in peak) == ("joined" in row),"invalid blocked GET")
        if "server" in peak:
            server = peak["server"]
            s = server["request"]
            check(s[:3] == [peak["lane"],j//20,1 if op == "GET" else 2],"wrong queue origin")
            durations(s)
            timing(s,server["poll"])
            witness = server["witness"]
            if witness:
                slot,ready,verified = witness
                check(0 <= slot < row["LOAD"]["completed"] and verified >= slot*10**9//rate and
                      0 < server["after_ns"] == c-upper(s[12],ready,verified) <= c-b,
                      "invalid post-send bound")
            else:
                check(server["after_ns"] == 0,"missing bound witness")


def collect(path):
    row = json.loads((path/"verified").read_bytes())
    check(row["case"] == path.name,"case mismatch")
    client = (path/"client").read_bytes()
    results = analyze(row,client)
    if (path/"requests.bin").exists():
        locate(results,client,(path/"requests.bin").read_bytes(),(path/"polls.bin").read_bytes())
    return results


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder",type=Path,nargs="+")
    for path in cli.parse_args().folder:
        for result in collect(path):
            print(json.dumps(dict(case=path.name,**result),separators=(",",":")))
