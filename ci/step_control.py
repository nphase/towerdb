# SPDX-License-Identifier: BUSL-1.1
"""Record and verify the repeated short and minute-scale pauses without a database."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

from durable_report import check
from guest_accounting import CPUS, SPAN, span
from guest_period import BASE, MINUTE, near_minute, predicted
from step_report import LIMIT, simultaneous


def simplify(raw):
    row = json.loads(raw)
    center = row["center"]
    workers = []
    for worker in row["workers"]:
        first,last = worker["first"][4],worker["last"][4]
        gaps = []
        prev = first
        for a,b,c,d in worker["gaps"]:
            wall,cpu,vol,invol = span(a,d)
            check(a[4] <= b[0] <= b[4] <= c[0] <= c[4] <= d[0] and b[4] >= prev,
                  "bad sample order")
            prev = c[4]
            gaps.append([b[4]-center,c[4]-b[4],wall,cpu,vol,invol])
        workers.append(dict(cpu=worker["cpu"], marks=worker["count"], first=first, last=last, gaps=gaps))
    return dict(base=row["base"], center=center, before=row["before"], after=row["after"],
                trace=sha256(raw).hexdigest(), workers=workers)


def check_all(rows):
    check(rows and all(b["center"]-a["center"]==MINUTE for a,b in zip(rows,rows[1:])),
          "missing or reordered clock runs")
    for row in rows:
        center = row["center"]
        check(row["base"] == BASE and (center-BASE)%MINUTE == 0 and
              len(bytes.fromhex(row["trace"]))==32 and row["before"][0] == row["after"][0] and
              all(b>=a for a,b in zip(row["before"][1:],row["after"][1:],strict=True)) and
              [s["cpu"] for s in row["workers"]] == list(CPUS), "invalid reference or CPU set")
        for w in row["workers"]:
            begin = w["first"]
            check(center-SPAN <= begin < center-SPAN+10000000 and w["last"] >= center+SPAN and
                  len(w["gaps"]) < w["marks"], "incomplete clock recording")
            for offset,dt,wall,cpu,vol,invol in w["gaps"]:
                at = center+offset
                check(begin <= at < at+dt <= w["last"] and LIMIT <= dt <= wall and
                      min(cpu,vol,invol) >= 0, "impossible gap or counter")
                begin = at+dt


def measure(row):
    center = row["center"]
    stamps = [[(center+x,center+x+dt) for x,dt,*_ in w["gaps"]] for w in row["workers"]]
    joint = simultaneous(stamps, center-SPAN, center+SPAN)
    all_gaps = [v for w in row["workers"] for v in w["gaps"]]
    outside = [v for v in all_gaps if not near_minute(center+v[0])]
    long = [v for v in all_gaps if v[1]>=2000000]
    return dict(n=len(all_gaps), outside=len(outside), hit=sum(predicted(center+v[0]) for v in outside),
                joint=len(joint), max_ns=max((b-a for a,b in joint), default=0),
                long=len(long), minute=sum(near_minute(center+v[0]) for v in long),
                switches=sum(v[4]+v[5] for v in long), throttled=row["after"][1]-row["before"][1],
                low=sum(5*v[3]<=v[1] for v in long))


def table(rows):
    yield "| Center s | Gaps ≥250 µs | Predicted outside minute | Gaps ≥2 ms in minute band | Four-way overlaps | Longest ms |"
    yield "|---:|---:|---:|---:|---:|---:|"
    for row in rows:
        v = measure(row)
        yield (f"| {row['center']//10**9} | {v['n']:,} | {v['hit']:,} / {v['outside']:,} | "
               f"{v['minute']} / {v['long']} | {v['joint']} | {v['max_ns']/1e6:.3f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    args = cli.parse_args()
    rows = ([simplify(raw) for raw in args.collect.read_bytes().splitlines()] if args.collect
            else list(map(json.loads,args.results.read_text().splitlines())))
    check_all(rows)
    if args.collect:
        for record in rows:
            print(json.dumps(record,separators=(",",":")))
    else:
        print("\n".join(table(rows)))
