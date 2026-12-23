# SPDX-License-Identifier: BUSL-1.1
"""Compare scheduled reads, published cleanup and resumed traffic on matched live images."""
import argparse
import json
from pathlib import Path

from drain_report import load
from durable_report import check
from read_interval import NS, ORDERS
from stream_check import fields, meets_deadline


def read_windows(folder, trial):
    """Identify seconds with evidence of at least one new cleanup publication."""
    sample_rows = json.loads((folder/"verified.json").read_text())["read_interval"]["samples"]
    with (folder/"stream.txt").open(encoding="ascii") as log:
        windows = [fields(line.split()[1:]) for line in log if line.startswith("WINDOW ")]
    first, reads, resumed = trial["read_interval"]["phases"]
    rate = windows[0]["gets"] + windows[0]["sets"]
    half = (first["gets"] + first["sets"])//rate
    check(first["sets"] == resumed["sets"] == 3*rate*half//20, "unequal mixed halves")
    pause = windows[half:-half]
    check(sum(w["gets"] for w in pause) == reads["gets"] and not any(w["sets"] for w in pause),
          "wrong read-only windows")
    result = []
    for i, w in enumerate(pause):
        # Both INFO requests must start and finish during this same
        # scheduled second. The counters are cross-owner snapshots.
        begin, end = (half+i)*NS, (half+i+1)*NS
        within = [s for s in sample_rows if begin <= s["start_ns"] <= s["end_ns"] <= end]
        commits = 0
        if len(within) >= 2:
            commits = sum(b["ring_async_commits"] - a["ring_async_commits"]
                          for a, b in zip(within[0]["owners"], within[-1]["owners"], strict=True))
        result.append(dict(w, elapsed=i+1, commits=commits))
    return result


def summarize(windows):
    return dict(windows=len(windows), lower_bound=sum(w["commits"] for w in windows),
                gets=sum(w["gets"] for w in windows), late=sum(w["late"] for w in windows),
                missed=sum(not meets_deadline(w["gets"], w["late"], w["p99_ns"], w["max_ns"])
                           for w in windows), worst=max((w["p99_ns"] for w in windows), default=None))


def compare(folder, order):
    check(order in ORDERS, "need ordinary cleanup and idle drain at the same trigger")
    trials = load(folder, order)
    for i in range(0, len(trials), 2):
        pair = trials[i:i+2]
        check(all("read_interval" in t for t in pair) and pair[0]["trial_pct"] == pair[1]["trial_pct"],
              "expected a fixed trigger and continuous reads in both runs")
        ordinary, paced = sorted(pair, key=lambda t: "pacing" in t)
        check("pacing" not in ordinary and "pacing" in paced, "expected one paced run")
        windows = read_windows(folder/paced["trial"], paced)
        matched = [w["elapsed"] for w in windows if w["commits"]]
        for t in pair:
            periods = windows if t is paced else read_windows(folder/t["trial"], t)
            t["read_interval"]["matched"] = summarize([w for w in periods if w["elapsed"] in matched])
            t["read_interval"]["indices"] = matched
    return trials


def tables(trials):
    yield "| Run | First GET p99 µs | Read-only GET p99 µs | Resumed GET p99 µs | First SET p99 µs | Resumed SET p99 µs |"
    yield "|---|---:|---:|---:|---:|---:|"
    for t in trials:
        first, reads, resumed = t["read_interval"]["phases"]
        cols = [first["p99_ns"], reads["p99_ns"], resumed["p99_ns"],
                first["set_p99_ns"], resumed["set_p99_ns"]]
        yield f'| {t["trial"]} | ' + " | ".join(f"{n/1000:,.1f}" for n in cols) + " |"
    yield ""
    yield "| Run | First late | Read-only late | Resumed late | Failing seconds | Peak backlog | Matched seconds | Late in matched seconds | Worst matched p99 µs |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        a, b, c = t["read_interval"]["phases"]
        m = t["read_interval"]["matched"]
        worst = f'{m["worst"]/1000:,.1f}' if m["windows"] else "—"
        yield (f'| {t["trial"]} | {a["late"]:,} | {b["late"]:,} | {c["late"]:,} | {t["missed"]} | '
               f'{t["peak_backlog"]:,} | {m["windows"]} | {m["late"]:,} | {worst} |')
    yield ""
    yield "| Run | Cleaning commits during reads | Idle confirmed s | Stale at pause | First bytes | Resumed bytes | Final stale | Final idle s |"
    yield "|---|---:|---:|---:|---:|---:|---:|---:|"
    for t in trials:
        r, s = t["read_interval"], t["settlement"]
        yield (f'| {t["trial"]} | {r["read_commits"]:,} | {r["confirmed_ns"]/NS:.2f} | {r["stale"]:,} | '
               f'{r["written"]:,} | {r["resumed"]:,} | {s["stale_pages"]:,} | {s["confirmed_ms"]/1000:.2f} |')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("order", choices=ORDERS)
    args = parser.parse_args()
    print("\n".join(tables(compare(args.folder, args.order))))
