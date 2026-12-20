# SPDX-License-Identifier: BUSL-1.1
"""Check cleanup traffic during paired descriptor delays and generate repeatable tables."""
import argparse
from bisect import bisect_left
import json
from pathlib import Path

from cycle_report import reuse_order, width_order
from descriptor_pulses import LENGTH, PULSE, TIMING, collect, verify
from durable_report import check


def backlog(path):
    row = collect(path, False)
    # From the trigger to 240 ms no owner can finish both copies of the
    # injected sequence. Check which work finished within that fixed budget.
    timing = (path/"timings.bin").read_bytes()[8:]
    commands = [[], []]
    for slot, (sent, end, gap_end, gap) in enumerate(TIMING.iter_unpack(timing)):
        check(sent <= gap_end-gap < gap_end <= end, "invalid client progress")
        is_set = (slot%20 + slot//20)%20 in (0, 7, 14)
        commands[is_set].append((slot*62500, sent, end))
    clocks = [[sorted(c) for c in zip(*cmd)] for cmd in commands]
    due, sent, done = map(sum, clocks[1])
    check(row["SET_SUM"] == dict(dispatch_ns=sent-due, rtt_ns=done-sent, elapsed_ns=done-due),
          "different SET recording")
    boundaries = sorted(clocks[0][1]+clocks[0][2]+clocks[1][1]+clocks[1][2])
    _, left, right = max((b-a, a, b) for a, b in zip(boundaries, boundaries[1:]))
    row["silence"] = dict(start=left, end=right,
                          pending=[[j, *p] for j, p in enumerate(TIMING.iter_unpack(timing))
                                   if p[0] <= left and p[1] >= right])
    pulses = list(PULSE.iter_unpack((path/"pulses.bin").read_bytes()))
    row["backlog"] = []
    for i in range(0, 8, 2):
        start = row["holds"]["origin"] + i*10**9
        ends = [[r[4]-row["start_ns"] for r in pulses[j:j+2*LENGTH]]
                for j in ((owner*8+i)*LENGTH for owner in range(4))]
        points = []
        for ms in (0, 60, 120, 180, 240):
            at = start + ms*10**6
            points.append(dict(get=[bisect_left(c, at) for c in clocks[0]],
                               set=[bisect_left(c, at) for c in clocks[1]],
                               released=[bisect_left(c, at) for c in ends]))
        row["backlog"].append(points)
    return row


def verify_backlog(row):
    silence = row["silence"]
    left, right = silence["start"], silence["end"]
    lanes = set()
    check(0 <= left < right, "negative silence")
    for slot, sent, end, gap_end, gap in silence["pending"]:
        check(0 <= slot < 192000 and slot*62500 <= sent <= left < right <= end and
              sent <= gap_end-gap < gap_end <= end and slot%20 not in lanes, "invalid outstanding request")
        lanes.add(slot%20)
    check(len(row["backlog"]) == 4, "incomplete backlog")
    for event, points in enumerate(row["backlog"]):
        check(len(points) == 5, "incomplete checkpoints")
        first = row["holds"]["origin"] + 2*event*10**9
        for j, p in enumerate(points):
            at = first + j*60000000
            due = (at + 62499)//62500
            # Every full group of twenty commands contains three SETs.
            sets = (due//20)*3 + sum((lane + due//20)%20 in (0, 7, 14) for lane in range(due%20))
            check(len(p["released"]) == 4 and p["get"][0] == due-sets and p["set"][0] == sets and
                  sum(p[k][1]-p[k][2] for k in ("get", "set")) <= 20, "wrong schedule or depth")
            for key in ("get", "set"):
                scheduled, sent, done = p[key]
                check(0 <= done <= sent <= scheduled, "impossible completion")
            for owner, count in enumerate(p["released"]):
                half, last = (row["holds"]["schedule"][2*event+h][owner][2] for h in (0, 1))
                check(0 <= count <= 2*LENGTH and (count >= LENGTH) == (half < at)
                      and (count == 2*LENGTH) == (last < at) and (j or not count), "wrong release time")
            if j:
                check(all(a <= b for k in p for a, b in zip(points[j-1][k], p[k], strict=True)),
                      "backlog counter decreased")


def verify_cleanup(rows, reuse_suite):
    expected = reuse_order() if reuse_suite else width_order()
    check([r["case"] for r in rows] == expected, "missing or reordered trial")
    for row in rows:
        verify(row, False)
        verify_backlog(row)
        info = row["info"]
        width = 7 if info["wide_reclaim"] else 4
        for o in info["owners"]:
            commits = o["ring_async_commits"]
            reads = o["ring_async_reads"]
            retired = o["ring_retired_pages"]
            limit = (commits+1)*width
            # A snapshot can include one started but unpublished slice.
            check(0 < commits <= retired <= 3*commits*width and
                  0 < o["ring_relocated_pages"] <= retired and
                  0 < o["ring_async_writes"] <= 3*(commits+1) and
                  0 < reads <= limit+commits+1, "invalid cleanup work")
            check((0 < o.get("ring_wide_commits", 0) <= commits if width == 7
                   else "ring_wide_commits" not in o), "wrong wide count")
            if reuse_suite:
                pages = o["ring_reclaim_read_pages"]
                reused = o["ring_reclaim_reused_pages"]
                check(0 <= reused and bool(reused) == bool(info["reuse_reclaim_reads"]) and
                      reads <= pages <= 3*reads and retired <= pages+reused <= 3*limit,
                      "invalid source page count")


def progress(rows):
    yield "| Mode | GETs due | GETs pending | GETs unsent | SETs due | SET replies verified | Descriptors released |"
    yield "|---|---:|---:|---:|---:|---:|---:|"
    for case in dict.fromkeys(r["case"].split("-")[1] for r in rows):
        events = [pts for r in rows if r["case"].split("-")[1] == case for pts in r["backlog"]]

        def delta(k, col):
            return sum(p[-1][k][col]-p[0][k][col] for p in events)

        pending = sum(p[-1]["get"][0]-p[-1]["get"][2] for p in events)
        unsent = sum(p[-1]["get"][0]-p[-1]["get"][1] for p in events)
        released = sum(sum(p[-1]["released"]) for p in events)
        yield (f"| {case.removeprefix('dpulse')} | {delta('get', 0):,} | {pending:,} | {unsent:,} | "
               f"{delta('set', 0):,} | {delta('set', 2):,} | {released:,} |")


def table(rows, reuse_suite):
    pages = " Read pages | Reused pages |" if reuse_suite else ""
    yield ("| Mode | Pass | Cleanup commits | Read commands |" + pages +
           " Written pages | GET p99 ms | Eight seconds p99 ms | ≥47.186 ms | Already waiting ≥47.186 ms |")
    yield "|---|" + "---:|" * (10 if reuse_suite else 8)
    for row in rows:
        info = row["info"]

        def total(k):
            return sum(o[k] for o in info["owners"])

        mode = row["case"].split("-")[1].removeprefix("dpulse")
        line = (f"| {mode} | {row['case'][-1]} | {info['checkpoints']:,} | "
                f"{total('ring_async_reads'):,} |")
        if reuse_suite:
            line += f" {total('ring_reclaim_read_pages'):,} | {total('ring_reclaim_reused_pages'):,} |"
        during = row["client"]["during"]
        yield (line + f" {info['pages_written']:,} | {row['GET']['p99_ns']/1e6:.3f} | "
               f"{during['p99_ns']/1e6:.3f} | {during['extreme']:,} | {during['prior']:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--reuse", action="store_true")
    args = cli.parse_args()
    order = reuse_order() if args.reuse else width_order()
    rows = ([backlog(args.collect/case) for case in order] if args.collect
            else list(map(json.loads, args.results.read_text().splitlines())))
    verify_cleanup(rows, args.reuse)
    if args.collect:
        for row in rows:
            print(json.dumps(row, separators=(",", ":")))
    else:
        print("\n".join(table(rows, args.reuse)))
        print()
        print("\n".join(progress(rows)))
