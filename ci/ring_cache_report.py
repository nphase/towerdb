# SPDX-License-Identifier: BUSL-1.1
"""Compare physical and log-order placement on the isolated SPDK fixture."""
import argparse
import json
from pathlib import Path

from cache_report import cache_counts
from cycle_ledger import write_volume
from cycle_report import validate
from durable_report import check
from group_probe_report import deadlines
from pcie_tail import bound

# Each slot is reused only on a fresh target. Reverse order at both sizes.
ORDER = ((10, True), (10, False), (11, False), (11, True),
         (9, True), (9, False), (12, False), (12, True))


def inspect(row, trial, ring):
    check(row["cache_trial"] == trial and not row["plan"].get("poll_gaps") and
          row["status"] == row["CAPACITY"]["refused"] == 0, "wrong or incomplete cache trial")
    validate(row, local_maintenance=True, ring_cache=ring)
    write_volume(row)
    cached, disk, skipped, hits, misses = cache_counts(row)
    info = row["info"]
    requests = sum(o[k] for o in info["owners"] for k in
                   ("async_gets", "expiry_reads", "ring_async_reads", "probe_reads"))
    check(hits >= cached and requests <= misses == info["trial_pages_read"] and
          all(o["ring_retired_pages"] > 32766 for o in info["owners"]),
          "missing page or reclamation evidence")
    d = deadlines(row)
    late = row["GET_LATE"]
    check(0 <= late["blocked_ns"] <= min(late["dispatch_ns"], row["DISPATCH"]["blocked_ns"]) and
          0 <= late["rtt_ns"] <= row["GET_SUM"]["rtt_ns"] and
          0 <= late["blocked"] <= d["late"], "invalid prior wait")
    floor, size, minimum, _ = bound(row)
    return dict(cached=cached, disk=disk, skipped=skipped, pages=misses, late=d["late"],
                seconds=d["missed_seconds"], floor=floor, size=size, minimum=minimum)


def compare(rows):
    check(len(rows) == len(ORDER) and len({r["digest"] for r in rows}) == 1,
          "incomplete comparison or different final values")
    return [inspect(r, *case) for r, case in zip(rows, ORDER, strict=True)]


def report(rows):
    stats = compare(rows)
    print("| Run | MiB | Order | Storage GETs | Pages read | GET p99 ms | RTT p99 µs | "
          "Response p99 ms | Late GETs | Missed seconds | At least 80% waiting |")
    print("|---:|---:|---|" + "---:|"*8)
    for i, (row, s) in enumerate(zip(rows, stats, strict=True), 1):
        policy = "Log" if row["info"].get("ring_cache") else "Physical"
        print(f'| {i} | {row["info"]["cache_mib"]} | {policy} | {s["disk"]:,} | {s["pages"]:,} | '
              f'{row["GET"]["p99_ns"]/1e6:,.2f} | {row["GET"]["rtt_p99_ns"]/1000:,.1f} | '
              f'{row["SIZ"]["p99_ns"]/1e6:,.2f} | {s["late"]:,} | {s["seconds"]} | '
              f'≥{s["minimum"]:,} of {s["size"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--results", type=Path)
    source.add_argument("--folders", type=Path, nargs=len(ORDER))
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    if args.folders:
        rows = []
        for folder in args.folders:
            path, = folder.glob("*/verified")
            rows.append(json.loads(path.read_text()))
    else:
        rows = [json.loads(line) for line in args.results.read_text().splitlines()]
    report(rows)
    if args.save:
        with args.save.open("x") as out:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=out)
