# SPDX-License-Identifier: BUSL-1.1
"""Count slow descriptor callbacks overlapping the first exchange in each client queue."""
import argparse
from bisect import bisect_right
import json
from pathlib import Path

from cut_replay import EARLY, RESULTS
from descriptor_impact import CASES, Impact, index, sources
from dispatch_report import TARGET
from durable_report import check
from lane_replay import replay
from pcie_trace import durations
from queue_origins import is_write

LIMITS = (1_250_000, 2_500_000, 5_000_000)
FIRST, ALL = CASES.index("first"), CASES.index("all")
COLUMNS = ("get","none","one","multiple")


def breakdown(record, events):
    """Report only the part after 250 us, on the request's owner."""
    enter, issue, ready = record[16] or record[5], record[6], record[11]
    parts = []
    for a,b,gap,kind,group in events:
        if record[2] == 2 and group == ready:
            check(a <= record[9] <= b <= record[10], "descriptor outside SET")
            start, end, kind = record[9], b, "own"
        else:
            start, end = enter, min(b,issue)
        cost = end-max(a+TARGET,start)
        if cost > 0:
            parts.append([a,b,gap,kind,cost])
    return parts


def label(write, first, total):
    if not write:
        return "get"
    if not total:
        return "none"
    return "one" if total == first else "multiple"


def references():
    def read(name):
        return list(map(json.loads,(RESULTS/name).read_text().splitlines()))
    return zip(sources(),read("queue-origins.jsonl")[4:14],read("gce-descriptor-impact.jsonl"),strict=True)


def analyze(path, reference):
    item, _, published = reference
    commands, origin = index(path,item)
    impact = Impact(commands)
    heads = [None]*20
    counts = {key:[0]*7 for key in COLUMNS}
    witness = {}
    longest = []
    first = total = 0

    def savings(x, rtt, spans):
        nonlocal first,total
        cuts = impact.savings(x,rtt,spans)
        first, total = cuts[FIRST], cuts[ALL]
        if (x[1]*20+x[0]-1) == EARLY:
            entries,ends = commands[x[4]]
            j = bisect_right(ends,x[16] or x[5])
            events = []
            while j < len(entries) and entries[j][0] < x[11]:
                a,b,gap,kind,ready = entries[j]
                events.append([a-origin,b-origin,gap,kind,None if ready is None else ready-origin])
                j += 1
            r = [v-origin if i >= 5 and v else v for i,v in enumerate(x)]
            parts = breakdown(r,events)
            check(sum(part[-1] for part in parts) == total, "excess total differs")
            witness.update(request=r,events=events,rtt=rtt,parts=parts)
        return (0,)

    def visit(slot, write, wait):
        k = slot%20
        if not wait:
            heads[k] = (label(write,first,total),slot,first,total)
            return
        group,head,one,all_cuts = heads[k]
        # Removing time only from the first request can advance this GET
        # at most by the minimum backlog since that request, including SETs.
        one, all_cuts = min(wait,one), min(wait,all_cuts)
        heads[k] = (group,head,one,all_cuts)
        if not write:
            if wait >= LIMITS[-1]:
                longest.append([slot,head,group,wait,one,all_cuts])
            values = counts[group]
            for i,n in enumerate((1,wait,one,all_cuts,*(wait >= t for t in LIMITS))):
                values[i] += n

    result = replay(path.resolve().parent,item,("observed",),savings,observe=visit)
    check(result["scenarios"]["observed"] == published["scenarios"]["observed"], "baseline mismatch")
    result.update(counts=counts,longest=longest,witness=witness,observer_sha256=item["observer_sha256"])
    verify(result,reference)
    return result


def verify(result, reference):
    item, queues, published = reference
    check(result["case"] == queues["case"] == item["row"]["case"]
          and all(result[k] == published[k] for k in ("case","trace_sha256","client_sha256","observer_sha256"))
          and result["scenarios"] == {"observed":published["scenarios"]["observed"]}, "wrong source")
    counts = result["counts"]
    check(set(counts) == set(COLUMNS), "missing queue class")
    for group,(n,wait,one,total,a,b,c) in counts.items():
        check(all(type(v) is int for v in counts[group])
              and n >= a >= b >= c >= 0 and wait >= one >= 0 and wait >= total >= one
              and wait >= LIMITS[0]*(a-b)+LIMITS[1]*(b-c)+LIMITS[2]*c+n-a
              and bool(n) == bool(wait), "inconsistent overlap counts")
        if group != "get":
            check((not n or bool(one) == (group != "none")) and
                  (group == "multiple" or total == one), "invalid time removed from SET")
    sums = list(map(sum,zip(*counts.values(),strict=True)))
    check(sums[:3] == [queues["blocked"],queues["wait"],sum(published["saved_ns"].values())]
          and sums[1]-counts["get"][1] == queues["set_wait"]
          and sums[3] <= queues["wait"]-published["scenarios"]["all"]["blocked_ns"],
          "queue counts disagree with original replay")
    previous = -1
    for slot,head,group,wait,one,all_cuts in result["longest"]:
        check(previous < slot < 960000 and not is_write(slot) and 0 <= head < slot
              and (slot-head)%20 == 0 and is_write(head) == (group != "get")
              and group in COLUMNS and 0 <= one <= all_cuts <= wait
              and LIMITS[-1] <= wait <= queues["peak"][4][3]-queues["peak"][4][2]
              and (group == "get" or (group == "none") == (one == 0))
              and (group != "none" or all_cuts == 0)
              and (group != "one" or one == all_cuts), "invalid long wait")
        previous = slot
    for key in COLUMNS:
        long = [e for e in result["longest"] if e[2] == key]
        check(len(long) == counts[key][-1] and
              all(sum(e[3+i] for e in long) <= counts[key][1+i] for i in range(3)), "long wait totals")
    peak = queues["peak"]
    if peak[4][3]-peak[4][2] >= LIMITS[-1]:
        check(any(e[:2] == [peak[4][0],peak[2][0]] and e[3] == peak[4][3]-peak[4][2]
                  for e in result["longest"]), "missing original peak")
    w = result["witness"]
    x,events = w["request"],w["events"]
    check(x[:3] == [EARLY%20+1,EARLY//20,2] and is_write(EARLY) and x[4] == 0
          and sum(durations(x)) <= w["rtt"], "wrong reference SET")
    enter = x[16] or x[5]
    expected = [entry for entry in item["commands"][0]["intervals"]
                if entry[1] > enter and entry[0] < x[11]]
    check([event[:2] for event in events] == expected, "different descriptor timeline")
    for a,b,gap,kind,ready in events:
        check(0 < gap <= b-a and kind in ("previous","cleaning","expiry")
              and (kind == "previous") == (ready is not None)
              and (ready is None or ready >= b), "bad callback")
    check(w["parts"] == breakdown(x,events), "wrong overlap amount")
    if queues["peak"][2][0] == EARLY:
        starter = queues["peak"][2]
        check(w["rtt"] == starter[5]-starter[4], "different starter round trip")


def table(rows):
    yield "| Run | Waiting GETs | GET starter | SET with zero | SET with one | SET with ≥2 | Wait ≥5 ms | Of those, SET with ≥2 |"
    yield "|---:|---:|---:|---:|---:|---:|---:|---:|"
    for run,(row,ref) in enumerate(zip(rows,references(),strict=True),5):
        verify(row,ref)
        counts = row["counts"]
        values = [counts[k][0] for k in COLUMNS]
        over = sum(v[-1] for v in counts.values())
        yield "| " + " | ".join(f"{n:,}" for n in (run,sum(values),*values,over,counts["multiple"][-1])) + " |"


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect",nargs="+",type=Path,help="directories containing original trace folders")
    source.add_argument("--results",type=Path)
    args = cli.parse_args()
    if args.collect:
        for ref in references():
            case = ref[0]["row"]["case"]
            folder, = (d/case for d in args.collect if (d/case).is_dir())
            print(json.dumps(analyze(folder,ref),separators=(",",":")),flush=True)
    else:
        print("\n".join(table(list(map(json.loads,args.results.read_text().splitlines())))))
