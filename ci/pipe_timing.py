# SPDX-License-Identifier: BUSL-1.1
"""Join ordered pipeline exchanges without subtracting timestamps across hosts."""
from array import array
from bisect import bisect_right
from collections import Counter
from hashlib import sha256

from arrival_depth import CAUSES
from cycle_ledger import layout, requests, width
from dispatch_report import percentile
from durable_report import check
from pcie_trace import REQUEST, durations

TARGET = 250_000
CAPS = (0,50_000,75_000,100_000,125_000,150_000,200_000)
SPLITS = ("server","outside","both","combined")
FIELDS = ("elapsed","dispatch","rtt","server","outside","queue","io","handoff","other",
          "without_io","without_server")


def crossing(a,b):
    if a >= TARGET:
        return "both" if b >= TARGET else "server"
    return "outside" if b >= TARGET else "combined"


def read_caps(samples,thresholds):
    """Keep observed dispatch and other work fixed, shortening long reads only."""
    # A late GET stays late at cap C iff elapsed - read + C >= TARGET.
    # On-time GETs cannot become late when the read is shortened.
    ordered = sorted(thresholds)
    allowed = samples//100
    ceiling = None if len(ordered) <= allowed else max(-1,ordered[allowed]-1)
    return dict(max_ns=ceiling,late=[bisect_right(ordered,c) for c in CAPS])


class Group:
    def __init__(self):
        self.counts = Counter()
        self.parts = {k:array("q") for k in FIELDS}

    def add(self,dispatch,rtt,spans,read):
        server = sum(spans)
        outside = rtt-server
        elapsed = dispatch+rtt
        queue,io = spans[2],spans[5]
        handoff = spans[1]+spans[-2]
        other = server-queue-io-handoff
        self.counts["negative"] += outside < 0
        self.counts["reads"] += read
        self.counts["late"] += elapsed >= TARGET
        if rtt >= TARGET:
            self.counts[crossing(server,outside)] += 1
        for k,t in zip(FIELDS,(elapsed,dispatch,rtt,server,outside,queue,io,handoff,other,
                               elapsed-io,elapsed-server),strict=True):
            self.parts[k].append(t)

    def summary(self):
        # Exact nearest ranks, independent of the histogram rounding.
        n = len(self.parts["elapsed"])
        result = dict(n=n,**{k:self.counts[k] for k in ("negative","reads","late",*SPLITS)})
        result["times"] = {}
        for k,values in self.parts.items():
            ordered = sorted(values)
            result["times"][k] = [sum(values),ordered[n-n//100-1] if n else 0,
                                  n-bisect_right(ordered,TARGET-1)]
        return result


def offsets(raw,count):
    check(len(raw) == count*REQUEST.size,"wrong trace size")
    order = array("i",[-1])*count
    for i,s in enumerate(REQUEST.iter_unpack(raw)):
        lane,seq = s[:2]
        slot = seq*20+lane-1
        check(1 <= lane <= 20 and slot < count and order[slot] < 0,"bad server sequence")
        order[slot] = i*REQUEST.size
    return order


def join(r,client,raw):
    p = r["plan"]
    count,rate = r["LOAD"]["completed"],p["rate"]
    depth = p.get("pipeline_depth",1)
    check(sha256(client).hexdigest() == r["log"],"changed client recording")
    lines = (line.split() for line in client.splitlines() if line.startswith(b"CLIENT "))
    order = offsets(raw,count)
    owners = layout(p["keys"])
    origins = [None]*20
    finishes = [array("q") for _ in origins]
    previous_send = [0]*20
    pairs = {k:array("q") for k in ("GET","SET","depth","rtt")}
    after = Counter()
    free = [Group() for _ in range(3)]
    busy = Group()
    free_late = Counter()
    late = Counter()
    thresholds = array("q")
    win = [Counter() for _ in r["windows"]]
    reads = [0]*4
    overlap = peak = 0
    schedule = requests(p["keys"],count)
    for j,((key,put),line) in enumerate(zip(schedule,lines,strict=True)):
        _,lane,seq,op,a,b,c = line
        due,sent,finish = map(int,(a,b,c))
        i = j%20
        name = "SET" if put else "GET"
        check((int(lane),int(seq),op,due)==(i+1,j//20,name.encode(),j*10**9//rate),
              "request order or schedule changed")
        s = REQUEST.unpack_from(raw,order[j])
        if origins[i] is None:
            origins[i] = s[3]
        check(s[2] == 1+put and origins[i] == s[3] < 4 and s[4] == owners[key],
              "server route differs from key schedule")
        spans = durations(s)
        f = finishes[i]
        credit = f[-depth] if len(f) >= depth else 0
        check(max(credit,due,previous_send[i]) <= sent <= finish and (not f or f[-1] <= finish),
              "invalid send, credit or completion order")
        previous_send[i] = sent
        inflight = len(f)-bisect_right(f,sent)
        peak = max(peak,inflight+1)
        overlap += inflight > 0
        pairs[name].append(finish-due)
        if not put:
            ahead = len(f)-bisect_right(f,due)
            wait = max(0,credit-due)
            pairs["depth"].append(ahead)
            pairs["rtt"].append(finish-sent)
            reads[s[4]] += bool(s[7])
            if wait:
                index = j-depth*20
                after["after_set" if (index%20+index//20)%20 in (0,7,14) else "after_get"] += 1
            w = win[j//rate]
            w["blocked_ns"] += wait
            w["other_ns"] += sent-due-wait
            w["late"] += finish-due >= TARGET
            group = busy if ahead else free[width(key)]
            group.add(sent-due,finish-sent,spans,bool(s[7]))
            if finish-due >= TARGET:
                thresholds.append(TARGET-(finish-due)+spans[5])
                dispatch = sent-due >= TARGET
                rtt = finish-sent >= TARGET
                cause = ("both" if dispatch and rtt else "dispatch_only" if dispatch
                         else "rtt_only" if rtt else "combined")
                if not ahead:
                    free_late[cause] += 1
                late[cause] += 1
                late["dispatch_ns"] += sent-due
                late["rtt_ns"] += finish-sent
                late["blocked"] += wait > 0
                late["blocked_ns"] += wait
        f.append(finish)
    for j,w in enumerate(r["windows"],1):
        v = win[j-1]
        check(all(w[k] == v[k] for k in ("late","blocked_ns","other_ns")) and
              w["backlog"] == j*rate-sum(bisect_right(f,j*10**9) for f in finishes),"wrong window")
    check(all(late[k] == v for k,v in r["GET_LATE"].items()),"different late GET accounting")
    check(all(after[k] == r["DISPATCH"][k] for k in ("after_get","after_set")) and
          max(0,max(f[-1] for f in finishes)-p["seconds"]*10**9) == r["LOAD"]["drain_ns"],
          "different blocking or drain")
    for name in ("GET","SET"):
        times = sorted(pairs[name])
        check(sum(times) == r[name+"_SUM"]["elapsed_ns"] and
              all(percentile(times,bp) == r[name][field] for bp,field in
                  ((5000,"p50_ns"),(9900,"p99_ns"),(9990,"p999_ns"),(9999,"p9999_ns"))),
              "different client histogram")
    check(percentile(sorted(pairs["rtt"]),9900) == r["GET"]["rtt_p99_ns"],"different RTT rank")
    ahead = sorted(pairs["depth"])
    expected = dict(samples=len(ahead),free=bisect_right(ahead,0),max=ahead[-1],
                    **{f"p{k-1}":ahead[-(len(ahead)//k+1)] for k in (100,1000,10000)},
                    **{"free_"+k:free_late[k] for k in CAUSES})
    check(expected == r["GET_AHEAD"],"arrival counters differ from individual records")
    if depth > 1:
        check(r["PIPELINE"]["peak"] == peak and r["PIPELINE"]["overlapped"] == overlap,
              "different overlap or peak")
    return dict(trace=sha256(raw).hexdigest(),origins=origins,reads=reads,peak=peak,overlap=overlap,
                caps=read_caps(len(ahead),thresholds),
                free=[g.summary() for g in free],busy=busy.summary())
