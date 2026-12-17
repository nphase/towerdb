# SPDX-License-Identifier: BUSL-1.1
"""Compare synchronous and asynchronous old-key verification on the same SPDK target shape."""
import argparse
import json
from pathlib import Path

from durable_report import check
from work_report import read, totals, validate_work

CASES = (("sync", "plain", 1), ("probe", "plain", 1), ("probe", "plain", 2),
         ("sync", "plain", 2), ("sync", "trace", 1), ("probe", "trace", 1))
ORDER = [f"{engine}-{n}-{mix}-{mode}-rotate-{i}" for n in (2, 4)
         for mix in ("uniform", "hot") for engine, mode, i in CASES]


def validate_probes(row):
    validate_work(row)
    info = row["info"]
    enabled = row["case"].startswith("probe-")
    check(info["async_probes"] == int(enabled), "wrong probe policy")
    total = overlap = joined = leaders = 0
    for o in info["owners"]:
        submitted, concurrent, followers = o["probe_reads"], o["gets_during_probe"], o["joined_sets"]
        # The preload inserts each key once. Every subsequent SET is an
        # overwrite, including followers of another queued SET. Only group
        # leaders issue async probes. The cache stays disabled in both arms.
        head = o["async_commits"] - o["keys"]
        check(0 < head and 0 <= followers <= head * (info["group_sets"] - 1), "publication groups")
        check(submitted == (head if enabled else 0), "leader probes")
        check(0 <= concurrent <= min(o["async_gets"], submitted * (info["read_depth"] - 1)),
              "GETs during probes")
        total += submitted
        overlap += concurrent
        joined += followers
        leaders += head
    check(leaders + joined == row["SET"]["samples"], "SET accounting")
    return total, overlap, joined


def report(rows):
    check([r["case"] for r in rows] == ORDER, "probe trial coverage")
    print("| Case | GET P99 | GET P99.9 | SET P99 | GET dispatch | GET RTT | In window | Ops/s | CPU µs/op | "
          "Probes | Overlap | Joined | Switches |")
    print("|---|" + "---:|"*12)
    for r in rows:
        reads, overlap, joined = validate_probes(r)
        g, s = r["GET"], r["SET"]
        cpu = r["ticks"] * 1e6 / r["hz"] / 196096
        rate = 192000 * 1e9 / (6e9 + r["LOAD"]["drain_ns"])
        print(f"| {r['case'].replace('-rotate-', '-')} | {g['p99_ns']/1000:,.1f} | "
              f"{g['p999_ns']/1000:,.1f} | {s['p99_ns']/1000:,.1f} | {g['dispatch_p99_ns']/1000:,.1f} | "
              f"{g['rtt_p99_ns']/1000:,.1f} | {r['LOAD']['in_window']:,} | {rate:,.0f} | "
              f"{cpu:.2f} | {reads:,} | {overlap:,} | {joined:,} | {r['info']['checkpoints']} |")
    print()
    print("| Traced run | Gaps | Longest ms | Source probe ms | In gaps ms | "
          "Progress ms | SET prepare µs | GET queue µs | Late GETs |")
    print("|---|" + "---:|"*8)
    for r in rows:
        if "work" not in r:
            continue
        t = r["trace"]
        active = totals(r["work"], "ns")
        gaps = totals(r["work"], "gap_ns")
        peak = max(p["max_ns"] for p in t["polling"])

        def mean(op, stage):
            elapsed = sum(t["groups"][f"{origin}_{op}"]["sum_ns"][stage]
                          for origin in ("local", "remote"))
            return elapsed / r[op.upper()]["samples"] / 1000

        late = sum(t["groups"][k]["late"] for k in ("local_get", "remote_get"))
        print(f"| {r['case'].split('-trace')[0]} | {t['gaps']:,} | {peak/1e6:,.2f} | "
              f"{active['source_probe']/1e6:,.2f} | {gaps['source_probe']/1e6:,.2f} | "
              f"{active['progress']/1e6:,.2f} | {mean('set','prepare'):,.2f} | "
              f"{mean('get','queue'):,.2f} | {late:,} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([read(args.input / name) for name in ORDER] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
