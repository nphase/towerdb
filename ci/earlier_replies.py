# SPDX-License-Identifier: BUSL-1.1
"""How many earlier exchanges must change for a GET to reach its deadline?"""
from durable_report import check
from step_report import TICK, LIMIT, ORIGINAL

BUDGETS = (0,1,2,4,8,16)
LABELS = (*map(str,BUDGETS), "all")
LIMITS = {"late":LIMIT, "extreme":ORIGINAL}


def remaining(commands, lanes=20, tick=TICK, limits=LIMITS):
    # best[lane][k] is the earliest finish of the prefix with up to k
    # zero-duration exchanges on that lane. Choices can differ per GET.
    best = [[0]*(BUDGETS[-1]+1) for _ in range(lanes)]
    counts = {level:dict.fromkeys(LABELS,0) for level in limits}
    for j,(put,sent,end,_,_) in enumerate(commands):
        prefix = best[j%lanes]
        due = j*tick
        free = max(due,prefix[0])
        check(free <= sent <= end, "overlapping client exchanges")
        service = end-free
        if not put:
            # Score before updating, so this GET always pays its own cost.
            for level,limit in limits.items():
                if end-due < limit:
                    continue
                result = counts[level]
                result["all"] += service >= limit
                for k in BUDGETS:
                    if max(due,prefix[k])+service-due < limit:
                        break
                    result[str(k)] += 1
        if free == due:
            # No earlier work can pull this request before its arrival.
            prefix[1:] = [due]*BUDGETS[-1]
        else:
            for k in range(BUDGETS[-1],0,-1):
                prefix[k] = min(max(due,prefix[k])+service, max(due,prefix[k-1]))
        prefix[0] = end
    return counts


def verify(result, observed):
    check(set(result) == set(LIMITS), "wrong deadline thresholds")
    for level,d in result.items():
        check(set(d) == set(LABELS) and d["0"] == observed[level] and
              all(type(v) is int and v >= 0 for v in d.values()) and
              [d[k] for k in LABELS] == sorted(d.values(),reverse=True), "bad prior reply bound")
    check(all(result["late"][k] >= result["extreme"][k] for k in LABELS), "wrong threshold order")
