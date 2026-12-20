# SPDX-License-Identifier: BUSL-1.1
"""Inspect data and descriptor completion delays from a stopped --trace-progress server."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from progress_report import Q, check, parse

LIMIT = 250_000
TIGHT = 50_000
FIELDS = ("count", "late", "frequent", "excess_ns", "end_ns", "ns", "checks", "gap_ns")
KINDS = {"B": "data", "D": "descriptor"}


def summarize(lines, owners, *, require_reads=False):
    check(1 <= owners <= 64, "invalid owner count")
    lines = list(lines)
    rows = parse(lines, owners)
    windows = {(x["owner"], x["tick"]): x for x in rows}
    totals = [{kind: dict(count=0, late=0, frequent=0, excess_ns=0, first=None)
               for kind in KINDS.values()} for _ in range(owners)]
    seen = set()
    delayed, nested = {}, {}
    for line in lines:
        if line.startswith("DESCRIPTOR_READS "):
            _, owner, tick, *values = line.split()
            key = int(owner), int(tick)
            check(len(values) == 5 and key not in nested, "invalid descriptor read row")
            nested[key] = tuple(map(int, values))
            continue
        if not line.startswith("WRITE_PROGRESS "):
            continue
        _, owner, tick, code, *values = line.split()
        owner, tick = int(owner), int(tick)
        check((owner, tick) in windows and code in KINDS and len(values) == len(FIELDS)
              and (owner, tick, code) not in seen, "missing window or duplicate write row")
        seen.add((owner, tick, code))
        d = dict(zip(FIELDS, map(int, values)))
        n, late, tight, excess, end, ns, checks, gap = d.values()
        win = windows[owner, tick]
        check(min(d.values()) >= 0 and n > 0 and tight <= late <= n <= win["writes"],
              "invalid write counters")
        win["writes"] -= n
        if late:
            check(end//Q == tick and LIMIT <= ns <= min(end, win["io_ns"])
                  and gap <= ns <= (checks+1)*gap and ns-LIMIT <= excess <= late*(win["io_ns"]-LIMIT)
                  and int(gap < TIGHT) <= tight <= late-int(gap >= TIGHT),
                  "invalid late write")
        else:
            check(not any((tight, excess, end, ns, checks, gap)), "unexpected late write")
        if late and code == "D":
            delayed[owner, tick] = late, end, ns
        t = totals[owner][KINDS[code]]
        for k in FIELDS[:4]:
            t[k] += d[k]
        if late and (not t["first"] or end-ns < t["first"]["start_ns"]):
            t["first"] = dict(start_ns=end-ns, end_ns=end, checks=checks, gap_ns=gap)
    check(all(not x["writes"] for x in rows), "missing WRITE_PROGRESS rows")
    if nested or require_reads:
        check(nested.keys() == delayed.keys(), "missing or unexpected descriptor read counters")
        for t in totals:
            t["descriptor"].update(with_reads=0, completions=0, dense=0)
        for key, (late, end, ns) in delayed.items():
            covered, count, dense, first, silence = nested[key]
            check(min(nested[key]) >= 0 and dense <= covered <= late and count >= covered+dense
                  and first <= count and 0 < silence <= ns <= (first+1)*silence,
                  "inconsistent descriptor read totals")
            first_dense = int(2*silence < ns)
            remaining = covered - int(first > 0)
            rest_dense = dense-first_dense
            check(0 <= rest_dense <= remaining < late and count-first >= remaining+rest_dense
                  and bool(count-first) == bool(remaining), "wrong first descriptor reads")
            t = totals[key[0]]["descriptor"]
            t["with_reads"] += covered
            t["completions"] += count
            t["dense"] += dense
            if (t["first"]["start_ns"], t["first"]["end_ns"]) == (end-ns, end):
                t["first"].update(reads=first, silence_ns=silence)
    return totals


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("log", type=Path)
    cli.add_argument("--owners", type=int, required=True)
    cli.add_argument("--require-reads", action="store_true", help="reject legacy logs without delayed descriptor read counts")
    opt = cli.parse_args()
    try:
        by_owner = summarize(opt.log.read_text().splitlines(), opt.owners, require_reads=opt.require_reads)
    except (OSError, ValueError) as e:
        cli.error(str(e))
    for owner, entry in enumerate(by_owner):
        print(json.dumps(dict(owner=owner, **entry)))
