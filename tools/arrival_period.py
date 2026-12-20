# SPDX-License-Identifier: BUSL-1.1
"""Test a candidate period of GET deadline misses on later arrivals in a latency trace."""
import argparse
from fractions import Fraction
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from dispatch_report import percentile, TARGET
from durable_report import check


def band(points, period, window):
    """First starting phase maximizing training hits, including wraparound."""
    check(0 < window < period, "window must be shorter than the period")
    check(points, "no training misses")
    phases = sorted(t % period for t in points)
    circle = phases + [p+period for p in phases]
    best = right = 0
    start = None
    for i, t in enumerate(phases):
        while right < len(circle) and circle[right]-t < window:
            right += 1
        if right-i > best:
            best, start = right-i, t
    return start, best


def examine(lines, period_us, window_us, train_seconds):
    period = Fraction(period_us)*1000
    scale = period.denominator
    width = window_us*1000*scale
    boundary = train_seconds*10**9
    check(0 < width < period.numerator and 0 < 2*period <= boundary, "invalid window or training time")
    plan = None
    training, test = [], []
    count = 0
    for line in lines:
        if line.startswith("keys="):
            check(plan is None, "multiple plans")
            fields = line.split()
            plan = dict(part.split("=") for part in fields)
            check(len(fields) == len(plan), "duplicate plan field")
            rate, seconds, clients = [int(plan[k]) for k in ("rate","seconds","clients")]
            check(0 < clients <= 64 and rate > 0 and seconds*10**9-boundary >= 2*period,
                  "need at least two periods in each part")
            last = [0]*clients
        if not line.startswith("CLIENT "):
            continue
        row = line.split()
        check(plan and len(row) in (7,9) and row[3] in ("GET","SET"), "bad or refused request")
        lane, seq = int(row[1])-1, int(row[2])
        due, sent, end = map(int,row[4:7])
        check((lane,seq) == (count%clients,count//clients) and due == count*10**9//rate and
              max(due,last[lane]) <= sent < end, "invalid arrival order")
        if len(row) == 9:
            stop, gap = map(int, row[7:])
            check(sent <= stop-gap < stop <= end, "invalid poll interval")
        last[lane] = end
        count += 1
        if row[3] == "GET":
            (training if due < boundary else test).append((due,end-due))
    check(plan and count == rate*seconds and training and test, "incomplete trace")
    times = [d*scale for d,v in training if v >= TARGET]
    start, best = band(times, period.numerator, width)
    def score(data):
        return dict(n=len(data), late=sum(v>=TARGET for v in data), p99_ns=percentile(sorted(data),9900))
    inside, outside = [], []
    for due, value in test:
        bucket = inside if (due*scale-start)%period.numerator < width else outside
        bucket.append(value)
    check(inside and outside, "no test samples on one side of the window")
    return dict(period_us=str(period_us), window_us=window_us, training_seconds=train_seconds,
                start_ns=start/scale, train_misses=len(times), train_hits=best,
                test=score(inside+outside), inside=score(inside), outside=score(outside))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("log", type=Path)
    cli.add_argument("--period-us", required=True, help="interval in microseconds, decimal or fraction")
    cli.add_argument("--window-us", required=True, type=int, help="width in microseconds")
    cli.add_argument("--train-seconds", type=int, default=2)
    args = cli.parse_args()
    try:
        with args.log.open() as stream:
            print(json.dumps(examine(stream, args.period_us, args.window_us, args.train_seconds)))
    except (OSError,ValueError,KeyError,ZeroDivisionError) as error:
        cli.error(str(error))
