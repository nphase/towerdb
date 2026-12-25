# SPDX-License-Identifier: BUSL-1.1
"""Group long waits on serial connections by time and compare concurrent paired reads."""
from bisect import bisect_right
from dataclasses import dataclass
from heapq import merge
from operator import attrgetter

from paired_reads_report import LANES, PERIOD, SLOT, SSD_FLOOR, check, table


@dataclass(slots=True, frozen=True)
class Exchange:
    slot: int
    write: bool
    owner: int
    ready: int
    sent: int
    finish: int

    @property
    def due(self):
        return self.slot*SLOT

    @property
    def cost(self):
        return self.finish-self.ready


class Arrays:
    """The companion client has at most one outstanding call across all four owners."""
    def __init__(self,times):
        self.calls = [(i*PERIOD+s,i*PERIOD+f,i%4) for i,(s,f) in enumerate(times)]
        self.ends = [end for _,end,_ in self.calls]
        check(all((0 if i==0 else self.ends[i-1])<=start<end
                  for i,(start,end,_) in enumerate(self.calls)),"overlapping companion calls")

    def overlap(self,start,end,owner=None):
        # Half-open intervals. An exchange may span multiple array calls.
        i = bisect_right(self.ends,start)
        same = total = 0
        while i<len(self.calls) and self.calls[i][0]<end:
            a,b,key_owner = self.calls[i]
            span = min(end,b)-max(start,a)
            total += span
            if key_owner==owner:
                same += span
            i += 1
        return same,total


def queues(lane):
    """Only include busy periods with a long GET. A SET can cross the bound first."""
    begin = 0
    for end in range(1,len(lane)+1):
        if end<len(lane) and lane[end].ready>lane[end].due:
            continue
        group = lane[begin:end]
        begin = end
        slow = [r for r in group if r.finish-r.due>=SSD_FLOOR]
        reads = sum(not r.write for r in slow)
        if reads:
            first = slow[0]
            # Include the command that crossed the threshold. Earlier
            # slots win ties. Subsequent exchanges cannot cause this wait.
            biggest = max((r for r in group if r.slot<=first.slot),key=attrgetter("cost"))
            yield group[0],first,biggest,reads


def bursts(chains):
    # Form connected components of [queue start, first crossing finish).
    # No assumed number of sockets, rounds or fixed time buckets.
    group = []
    last = 0
    for chain in sorted(chains,key=lambda c:c[0].ready):
        if group and chain[0].ready>=last:
            yield group
            group = []
        group.append(chain)
        last = max(last,chain[1].finish)
    if group:
        yield group


def nested_reply(exchange,lanes):
    """Did another lane complete an entire round trip to the same key owner?"""
    for lane in lanes:
        if lane[0].slot%LANES==exchange.slot%LANES:
            continue
        i = bisect_right(lane,exchange.sent,key=attrgetter("sent"))
        while i<len(lane) and lane[i].finish<exchange.finish:
            if lane[i].owner==exchange.owner:
                return True
            i += 1
    return False


def common_wait(lanes):
    # At each send time intersect the latest [send,finish) from
    # every lane. The maximum has to start at one of these sends.
    ends = [0]*len(lanes)
    best = (0,0,0)
    long = 0
    for r in merge(*lanes,key=attrgetter("sent")):
        k = r.slot%LANES
        check(ends[k]<=r.sent<r.finish,"invalid serial exchange")
        ends[k] = r.finish
        end = min(ends)
        span = end-r.sent
        long += span>=SSD_FLOOR
        if span>best[0]:
            best = span,r.sent,end
    return best,long


def outstanding(lanes,start,end):
    if start==end:
        return "–"
    counts = [[0,0] for _ in range(4)]
    for lane in lanes:
        i = bisect_right(lane,start,key=attrgetter("sent"))-1
        check(i>=0 and lane[i].finish>=end,"reply during common interval")
        r = lane[i]
        counts[r.owner][r.write] += 1
    return " ".join(f"{get}/{put}" for get,put in counts)


def reduced(lanes,arrays):
    # Keep the measured dispatch and reply durations outside the
    # selected intervals. Never charge inherited waiting a second time.
    results = [[] for _ in range(4)]
    for lane in lanes:
        last = [0]*len(results)
        for r in lane:
            same,total = arrays.overlap(r.ready,r.finish,r.owner)
            costs = (r.cost-same,0 if same else r.cost,r.cost-total,0 if total else r.cost)
            for i,cost in enumerate(costs):
                last[i] = max(last[i],r.due)+cost
                if not r.write:
                    results[i].append(last[i]-r.due)
            check(last[3]<=last[1]<=last[0]<=r.finish and last[3]<=last[2]<=last[0],
                  "non-monotone queue replay")
    return results


def ms(ns):
    return f"{ns/1e6:.6f}"


class QueueReport:
    def __init__(self):
        self.intersections,self.groups,self.replays = [],[],[]

    def add(self,i,row,lanes,expected):
        arrays = Arrays(row["arrays"]["times"])
        (span,start,end),long = common_wait(lanes)
        self.intersections.append([i,long,ms(start),ms(end),ms(span),ms(arrays.overlap(start,end)[1]),
                                   outstanding(lanes,start,end)])
        chains = [c for lane in lanes for c in queues(lane)]
        check(sum(c[3] for c in chains)==expected,"unaccounted long GET")
        for group in bursts(chains):
            starts,firsts,largest,reads = zip(*group)
            together = min(r.finish for r in firsts)-max(r.ready for r in starts)
            self.groups.append([i,ms(min(r.ready for r in starts)),ms(max(0,together)),
                                len(group),len({r.slot%LANES for r in starts}),sum(reads),
                                sum(r.write for r in starts),
                                sum(arrays.overlap(r.ready,r.finish,r.owner)[1]==0 for r in starts),
                                sum(r.cost>=SSD_FLOOR for r in largest),
                                sum(nested_reply(r,lanes) for r in largest)])
        labels = ("Key owner","Key owner, whole","Any owner","Any owner, whole")
        for label,times in zip(labels,reduced(lanes,arrays),strict=True):
            check(len(times)==row["GET"]["samples"],"incomplete replay")
            p99 = sorted(times)[(99*len(times)-1)//100]
            self.replays.append([i,label,ms(p99),sum(t>=250000 for t in times),
                                 sum(t>=SSD_FLOOR for t in times)])

    def print_tables(self):
        if self.groups:
            table(["Trace","First due ms","Common ms","Queues","Sockets","Long GETs","SET first",
                   "First clear of arrays","Largest ≥47.185920 ms","Same owner replied"],self.groups)
        table(["Trace","Long intersections","Start ms","End ms","Longest ms","With array ms",
               "GET/SET by owner"],
              self.intersections)
        table(["Trace","Removed","GET p99 ms","Late GETs","Long GETs"],self.replays)
