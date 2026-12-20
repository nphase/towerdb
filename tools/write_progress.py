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


def summarize(lines, owners):
    check(1 <= owners <= 64, "invalid owner count")
    rows = parse(lines, owners)
    windows = {(x["owner"], x["tick"]): x for x in rows}
    totals = [{kind: dict(count=0, late=0, frequent=0, excess_ns=0, first=None)
               for kind in KINDS.values()} for _ in range(owners)]
    seen = set()
    for line in lines:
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
        t = totals[owner][KINDS[code]]
        for k in FIELDS[:4]:
            t[k] += d[k]
        if late and (not t["first"] or end-ns < t["first"]["start_ns"]):
            t["first"] = dict(start_ns=end-ns, end_ns=end, checks=checks, gap_ns=gap)
    check(all(not x["writes"] for x in rows), "missing WRITE_PROGRESS rows")
    return totals


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("log", type=Path)
    cli.add_argument("--owners", type=int, required=True)
    opt = cli.parse_args()
    try:
        by_owner = summarize(opt.log.read_text().splitlines(), opt.owners)
    except (OSError, ValueError) as e:
        cli.error(str(e))
    for owner, entry in enumerate(by_owner):
        print(json.dumps(dict(owner=owner, **entry)))
