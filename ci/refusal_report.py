# SPDX-License-Identifier: BUSL-1.1
"""Join maximum-record refusals and first missed arrivals on the local test target."""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
import json
from pathlib import Path

from durable_report import check
from fill_report import SCANS, read, report
from pressure_report import maintenance, overlap
from stall_report import CAUSES, INTERVALS, loopback_intervals, parse

ORDER = [name.replace("scan-", "mark-") for name in SCANS]
OPS = ("GET", "SET", "REFUSED")


def headroom(rows, server):
    markers = {}
    for line in server.splitlines():
        if line.startswith("FULL "):
            lane, seq, pages, copying = map(int, line.split()[1:])
            key = lane, seq
            check(key not in markers and 0 <= pages <= 3 and copying in (0, 1),
                  "invalid or duplicate refusal")
            markers[key] = (pages, copying)
    by_state = Counter()
    refused, writes = [], []
    for r in rows:
        if r.op == "REFUSED":
            key = r.lane, r.seq
            check(key in markers and not r.submitted, "missing refusal or unexpected publication")
            by_state[markers.pop(key)] += 1
            refused.append(r.ready)
        elif r.op == "SET":
            check(r.submitted, "missing durable publication")
            writes.append(r.submitted)
    check(not markers, "unpaired refusal")
    states = [[free, copying, count] for (free, copying), count in sorted(by_state.items())]
    return states, sorted(refused), sorted(writes)


def spans(refused, writes, switches, end, rows=(), base=0):
    # A full source cannot take another three-page append before switching.
    # Start at the first observed refusal, not the last successful SET. Stop
    # at the last client response if the next switch is outside the trial.
    windows = {}
    for t in refused:
        i = bisect_right(switches, t)
        windows.setdefault(i, t)
    boundaries = []
    for i, t in windows.items():
        until = switches[i] if i < len(switches) else end
        check(t <= until <= end and bisect_right(writes, t) == bisect_left(writes, until),
              "successful SET before bank switch")
        boundaries.extend((t, until))
    durations = [b-a for a, b in zip(boundaries[::2], boundaries[1::2])]
    # Classify by scheduled arrival so a client backlog cannot move the
    # observation into a later bank. This is association, not causality.
    full = [r for r in rows if r.op == "GET" and bisect_right(boundaries, base+r.scheduled) % 2]
    return dict(periods=len(durations), open_end=int(len(switches) in windows),
                stuck_ns=sum(durations), longest_ns=max(durations, default=0),
                full_gets=len(full), full_late=sum(r.finish-r.scheduled >= 250000 for r in full))


def inspect_trace(client, server):
    rows, gaps, stats = parse(client, server, capacity=True)
    intervals = loopback_intervals(client, rows)
    base = int(next(line.split()[1] for line in client.splitlines() if line.startswith("LOOPBACK_START ")))
    end = base + max(r.finish for r in rows)
    slices = maintenance(server)
    switches = [b for a, b, _, switch in slices if switch and base <= b <= end]
    copying = overlap([(a, b) for a, b, copy, _ in slices if copy])
    states, refused, writes = headroom(rows, server)
    windows = spans(refused, writes, switches, end, rows, base)

    # A connection has one request outstanding. Find the first request
    # that finished after the next arrival, and the head of the worst chain.
    stride = stats["plan"]["clients"]
    first = {}
    peak = blocked = 0
    worst = None
    for i in range(len(rows)-stride):
        r = rows[i]
        late = r.finish - rows[i+stride].scheduled
        if late > 0:
            blocked += 1
            first.setdefault(r.lane, i)
        if late > peak:
            peak, worst = late, i
    while worst is not None and worst >= stride and rows[worst-stride].finish > rows[worst].scheduled:
        worst -= stride

    def detail(i):
        r = rows[i]
        begin, finish = base+r.sent, base+r.finish
        sent = min(r.output, finish)
        return dict(lane=r.lane, seq=r.seq, op=r.op, dispatch=r.sent-r.scheduled,
                    before=r.admitted-begin, server=sent-r.admitted, after=finish-sent,
                    copy_ns=copying(begin, finish))

    return dict(paired=len(rows), states=states, switches=len(switches), **windows,
                blocked=blocked, peak_ns=peak, first=[detail(i) for i in first.values()],
                onset=detail(worst) if worst is not None else None,
                late=sum(intervals["counts"].values()), causes=intervals["counts"],
                gap_count=len(gaps), copy_ns=copying(base, end))


def collect(path):
    row = read(path)
    row["trace"] = inspect_trace((path/"client").read_text(), (path/"server").read_text())
    return row


def verify(r):
    t = r["trace"]
    refused = r["CAPACITY"]["refused"]
    states = t["states"]
    check(t["paired"] == r["CAPACITY"]["offered"] and t["gap_count"] >= 0 and
          sum(n for _, _, n in states) == refused and
          all(0 <= free <= 3 and copy in (0, 1) and n > 0 for free, copy, n in states)
          and len({(f, c) for f, c, _ in states}) == len(states), "refusal states")
    duration = 12*10**9 + r["LOAD"]["drain_ns"]
    check(0 <= t["copy_ns"] <= duration and
          0 <= t["periods"] - t["open_end"] <= t["switches"] <= r["info"]["checkpoints"] and
          t["open_end"] in (0, 1) and t["periods"] <= refused and
          bool(t["periods"]) == bool(refused) and
          0 <= t["longest_ns"] <= t["stuck_ns"] <= duration and
          t["stuck_ns"] <= t["periods"] * t["longest_ns"], "full periods")
    check(0 <= t["full_late"] <= t["full_gets"] <= r["GET"]["samples"] and
          0 <= t["late"] - t["full_late"] <= r["GET"]["samples"] - t["full_gets"] and
          set(t["causes"]) == set(CAUSES) and t["late"] == sum(t["causes"].values()) and
          all(v >= 0 for v in t["causes"].values()), "late GET accounting")
    first = t["first"]
    stride = r["plan"]["clients"]
    check(len(first) == len({x["lane"] for x in first}) <= stride and
          len(first) <= t["blocked"] <= t["paired"]-stride and
          bool(first) == bool(t["blocked"]) == bool(t["onset"]) == (t["peak_ns"] > 0), "lane count")
    if t["onset"]:
        check(any(x["lane"] == t["onset"]["lane"] and x["seq"] <= t["onset"]["seq"]
                  for x in first), "missing first missed arrival")
    for x in first + ([t["onset"]] if t["onset"] else []):
        elapsed = sum(x[k] for k in INTERVALS)
        check(x["op"] in OPS and 1 <= x["lane"] <= stride and 0 <= x["seq"] < t["paired"]//stride-1
              and min(x[k] for k in INTERVALS) >= 0 and
              0 <= x["copy_ns"] <= elapsed-x["dispatch"] and
              0 < elapsed - stride * 10**9 // r["plan"]["rate"] <= t["peak_ns"], "onset accounting")


def pct(k, n):
    return f"{k/n:.2%}" if n else "–"


def tables(rows):
    report(rows, ORDER)
    print()
    print("| Case | Refused while copying | One page left | Periods | Open at end | Full ms | Longest ms | "
          "GET / SET / refused first | Peak wait ms | Start |")
    print("|---|" + "---:|"*8 + "---|")
    for r in rows:
        verify(r)
        t = r["trace"]
        first = Counter(x["op"] for x in t["first"])
        counts = " / ".join(str(first[k]) for k in OPS)
        onset = t["onset"]
        start = "none" if not onset else onset["op"] + " " + max(INTERVALS, key=onset.get)
        copying = sum(n for _, copy, n in t["states"] if copy)
        last = sum(n for free, _, n in t["states"] if free == 1)
        print(f"| {r['case'][5:]} | {copying:,} | {last:,} | {t['periods']} | {t['open_end']} | "
              f"{t['stuck_ns']/1e6:,.1f} | {t['longest_ns']/1e6:,.1f} | {counts} | "
              f"{t['peak_ns']/1e6:,.1f} | {start} |")

    print()
    print("| Case | GET during full | Late | Late % | Other GET | Late | Late % |")
    print("|---|" + "---:|"*6)
    for r in rows:
        t = r["trace"]
        a, late = t["full_gets"], t["full_late"]
        b, other = r["GET"]["samples"] - a, t["late"] - late
        print(f"| {r['case'][5:]} | {a:,} | {late:,} | {pct(late, a)} | "
              f"{b:,} | {other:,} | {pct(other, b)} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([collect(args.input / name) for name in ORDER] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    tables(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
