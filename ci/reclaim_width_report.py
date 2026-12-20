# SPDX-License-Identifier: BUSL-1.1
"""Compare equal-capacity automatic cleaner batches, including both cold scans."""
import argparse
import json
from pathlib import Path

from durable_report import check
from reclaim_reads_report import WIDTH_ORDERS, YIELD_ORDERS, compare
import set_queue
from stream_check import verify


def load(folder, order, pass_mode):
    check(order in WIDTH_ORDERS + YIELD_ORDERS, "expected a cleanup width or priority comparison")
    rows = compare(folder, order, settled=True, post_cleanup=pass_mode)
    queue = folder/"queue.jsonl"
    recorded = queue.exists()
    check(not recorded or "callbacks" in rows[0]["layout"], "queue summary without publication records")
    traces = list(map(json.loads, queue.read_text().splitlines())) if recorded else [None]*len(rows)
    check(len(traces) == len(rows), "wrong number of queue observations")
    for row, trace in zip(rows, traces):
        path = folder/row["trial"]
        receipt = json.loads((path/"verified.json").read_text())
        stream = verify(path/"stream.txt", deadlines=True, timing=True)
        layout = row["layout"]
        check(not layout["reserved"] and row["trial_pct"] == 75
              and row["keys"] == row["pass"]["checked"] == 16000, "wrong fixture")
        cleaner = receipt["cleaner"]
        writes = sum(o["writes"] for o in cleaner)
        # Even when client SETs share publications, the controller must
        # observe writes in addition to relocation runs and descriptors.
        check(writes + row["settlement"]["descriptors"] < layout["writes"],
              "no foreground writes")
        check(row["commits"] > 0 and not row["reads_saved"], "changed source read policy")
        timing = stream["timing"]
        row.update(cleaner_writes=writes, wait_ns=timing["blocked_ns"],
                   waiting=timing["after_get"]+timing["after_set"])
        if recorded:
            check(trace["trial"] == row["trial"], "misordered queue record")
            set_queue.validate(trace, stream, receipt)
            if order in YIELD_ORDERS:
                row["owner_queue"] = trace["owner_queue"]
                row["replay"] = trace["replay"]
            stats = trace["totals"]
            background = trace["overlap"]["background"]["commands"]
            row.update(owner_ns=sum(p["queue"] for p in stats["phases"].values()),
                       own_ns=sum(stats["commands"].values()),
                       other_ns=sum(trace["overlap"]["set"]["commands"].values()),
                       background_ns=sum(background.values()),
                       barriers_ns=background["first_flush"] + background["final_flush"],
                       tail=trace["tail"])
    return rows


def tables(rows):
    yield "| Run | GET p99 ms | RTT p99 ms | SET p99 ms | Late GETs | Waiting GETs | Peak backlog | Drain ms | First idle sample ms |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        yield (f"| {r['trial']} | {r['p99_ms']:,.3f} | {r['rtt_p99_ms']:,.3f} | {r['set_p99_ms']:,.3f} | "
               f"{r['late']:,} | {r['waiting']:,} | {r['peak_backlog']:,} | {r['drain_ms']:,.3f} | "
               f"{r['settlement']['observed_ms']:,.1f} |")
    yield ""
    priority = "yields" in rows[0]
    counter, label = ("yields", "Yields") if priority else ("wide_commits", "Wide")
    yield f"| Run | Cleaner commits | {label} | Reads | Writes | Flushes | Pages retired | Pages moved | All flushes | Write ratio | Pass commits |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        s = r["settlement"]
        yield (f"| {r['trial']} | {r['commits']:,} | {r[counter]:,} | {r['reads']:,} | "
               f"{r['cleaner_writes']:,} | {2*r['commits']:,} | {s['retired']:,} | {s['relocated']:,} | "
               f"{r['layout']['flushes']:,} | {r['controller_write_ratio']:.3f} | {r['pass']['generations']:,} |")
    yield ""
    yield "| Run | Pages per commit | Flushes per 1,000 retired | Commands per 1,000 retired | Moved / retired | Commands per SET |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        s = r["settlement"]
        pages, commits = s["retired"], r["commits"]
        io = r["reads"] + r["cleaner_writes"] + 3*commits
        yield (f"| {r['trial']} | {pages/commits:.2f} | {2000*commits/pages:.1f} | {1000*io/pages:.1f} | "
               f"{s['relocated']/pages:.2%} | {io/r['sets']:.2f} |")
    if "owner_queue" in rows[0]:
        yield ""
        yield "| Run | SET p50 µs | SET p99 µs | SET ≥250 µs | GET p50 µs | GET p99 µs | GET ≥250 µs |"
        yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"
        for r in rows:
            def columns(d):
                return f"{d['p50_ns']/1000:,.1f} | {d['p99_ns']/1000:,.1f} | {d['late']:,}"
            q = r["owner_queue"]
            yield f"| {r['trial']} | {columns(q['writes'])} | {columns(q['reads'])} |"
        yield ""
        yield "| Run | Exact p99 ms | Half SET queue | No SET queue | No SET publication | No SET service | Neither queue | No prior wait |"
        yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        for r in rows:
            values = [r["replay"][k]["p99_ns"] for k in (*set_queue.Replay.cases, "no_prior")]
            yield f"| {r['trial']} | " + " | ".join(f"{n/1e6:,.3f}" for n in values) + " |"
    if "owner_ns" in rows[0]:
        yield ""
        yield "| Run | Wait µs | Owner queue µs | Background µs | Of which flushes µs | Other SET µs | Own SET µs | GETs ≥47 ms | Of those ≥80% behind replies |"
        yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        for r in rows:
            t = r["tail"]
            values = [r[k]/(1000*r["gets"]) for k in ("wait_ns", "owner_ns", "background_ns",
                                                           "barriers_ns", "other_ns", "own_ns")]
            yield (f"| {r['trial']} | " + " | ".join(f"{n:,.1f}" for n in values)
                   + f" | {t['gets']:,} | {t['queued']:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", choices=WIDTH_ORDERS + YIELD_ORDERS)
    cli.add_argument("pass_mode", choices=("cut", "full"))
    args = cli.parse_args()
    print("\n".join(tables(load(args.folder, args.order, args.pass_mode))))
