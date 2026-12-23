# SPDX-License-Identifier: BUSL-1.1
"""Compare the cost of cleaning the same population with separate or combined source reads."""
import argparse
import json
from pathlib import Path

from admission_report import exact_deadlines
from cycle_report import wire_order
from durable_report import check
from duty_report import capture, stats
from maintenance_report import verify
from pcie_queue import read
from wire_hosts import same_pair

PHASES = ("sources", "drain", "stage", "publish")


def stages(slices, start, stop):
    """Use whole cleaner turns, excluding those crossing a measurement boundary."""
    check(len(slices) == 4 and start < stop, "invalid owner window")
    samples = {k: [] for k in (*PHASES, "total")}
    counts = []
    for jobs in slices:
        done, before = 0, 0
        for kind, times in jobs:
            if kind != "C" or times[-1] > stop:
                continue
            if times[0] < start:
                before += 1
                continue
            done += 1
            for name, a, b in zip(PHASES, times[:-1], times[1:], strict=True):
                samples[name].append(b-a)
            samples["total"].append(times[-1]-times[0])
        counts.append([done, before])
    return dict(span=stop-start, owners=counts, **{k: stats(v) for k, v in samples.items()})


def collect(folder, item):
    _, jobs, start, stop = capture(folder, item)
    return dict(case=item["row"]["case"], trace_sha256=item["trace"]["trace_sha256"],
                observer_sha256=item["observer_sha256"], **stages(jobs, start, stop))


def validate(item, record):
    check(record["case"] == item["row"]["case"] and
          record["trace_sha256"] == item["trace"]["trace_sha256"] and
          record["observer_sha256"] == item["observer_sha256"], "different cleaner recording")
    check(len(record["owners"]) == len(item["counts"]) == 4, "missing owners")
    for (done, before), owner in zip(record["owners"], item["counts"], strict=True):
        check(type(done) is int and type(before) is int and done > 0 and before >= 0
              and done+before == owner[0][0], "wrong cleaner turn count")
    count = sum(a for a, _ in record["owners"])
    total = record["total"]
    for name in (*PHASES, "total"):
        sample = record[name]
        check(set(sample) == {"count", "p50", "p99", "high", "ms", "ns"} and
              all(type(v) is int and v >= 0 for v in sample.values()) and
              sample["count"] == count and sample["p50"] <= sample["p99"] <= sample["high"] <= record["span"]
              and sample["high"] <= sample["ns"] <= min(count*sample["high"], 4*record["span"])
              and sample["ms"]*1000000 <= sample["ns"] and sample["ms"] <= count and
              (sample["ms"] > count//100) == (sample["p99"] >= 1000000) and
              all(sample[k] <= total[k] for k in ("p50", "p99", "high", "ms")),
              "inconsistent cleaner timings")
    check(sum(record[name]["ns"] for name in PHASES) == total["ns"], "unbalanced phases")


def verify_schedule(items):
    rows = [item["row"] for item in items]
    check([r["case"] for r in rows] == wire_order("pcie-source"), "incomplete source comparison")
    same_pair(rows, required=True)
    check(len({r["digest"] for r in rows}) == len({r["info"]["scratch_device_pages"] for r in rows}) == 1,
          "different workload or storage")
    for item in items:
        verify(item)
    traces = [(i, item) for i, item in enumerate(items, 1) if "trace" in item]
    check([i for i, _ in traces] == [1, 2, 5, 6], "wrong instrumentation")
    return traces


def report(items, records):
    traces = verify_schedule(items)
    check(len(traces) == len(records), "missing cleaner recordings")
    for (_, item), record in zip(traces, records, strict=True):
        validate(item, record)
    print("| Run | Combined | Trace | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | "
          "Min free pages |")
    print("|---:|---|---|---:|---:|---:|---:|---:|")
    for i, item in enumerate(items, 1):
        row = item["row"]
        m, g = row["info"], row["GET"]
        mode = "yes" if m["coalesce_reclaim_reads"] else "no"
        trace = "yes" if "trace" in item else "no"
        print(f'| {i} | {mode} | {trace} | {g["p99_ns"]/1e6:.3f} | {g["rtt_p99_ns"]/1e6:.3f} | '
              f'{row["SET"]["p99_ns"]/1e6:.3f} | {exact_deadlines(row)["late"]:,} | '
              f'{min(o["ring_min_free_pages"] for o in m["owners"]):,} |')
    print()
    print("| Run | Turns committed | Source commands | Commands saved | Source MiB | "
          "KiB per command | Relocation writes | Pages retired |")
    print("|"+"---:|"*8)
    for i, item in enumerate(items, 1):
        owners = item["row"]["info"]["owners"]
        turns, reads, saved, pages, writes, retired = [
            sum(o["ring_"+field] for o in owners) for field in
            ("async_commits", "async_reads", "async_reads_saved", "reclaim_read_pages",
             "async_writes", "retired_pages")]
        print(f"| {i} | {turns:,} | {reads:,} | {saved:,} | {pages/256:,.1f} | "
              f"{4*pages/reads:.2f} | {writes:,} | {retired:,} |")
    print()
    print("| Run | Complete turns | Source p50 µs | Source p99 µs | Source ≥1 ms | "
          "Drain p99 µs | Publication p99 µs | Turn p99 µs | Source s | Drain s |")
    print("|"+"---:|"*10)
    for (i, _), record in zip(traces, records, strict=True):
        sources, drain = record["sources"], record["drain"]
        print(f'| {i} | {sources["count"]:,} | {sources["p50"]/1e3:.1f} | {sources["p99"]/1e3:,.1f} | '
              f'{sources["ms"]:,} | {drain["p99"]/1e3:,.1f} | {record["publish"]["p99"]/1e3:,.1f} | '
              f'{record["total"]["p99"]/1e3:,.1f} | {sources["ns"]/1e9:.3f} | {drain["ns"]/1e9:.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--recordings", type=Path)
    mode.add_argument("--timings", type=Path)
    args = cli.parse_args()
    items = read(args.results)
    if args.recordings:
        for _, item in verify_schedule(items):
            timing = collect(args.recordings, item)
            validate(item, timing)
            print(json.dumps(timing, separators=(",", ":")), flush=True)
    else:
        report(items, read(args.timings))
