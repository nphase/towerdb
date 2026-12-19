# SPDX-License-Identifier: BUSL-1.1
"""Compare matched two-page and 512-page remote database runs."""
import argparse
from pathlib import Path

from admission_report import exact_deadlines
from cycle_report import wire_order
from durable_report import check
from maintenance_report import verify
from pcie_commands import concurrent
from pcie_queue import read
from wire_hosts import same_pair


def pairs(items, *, cache=False):
    suite = "pcie-cache" if cache else "pcie-rotation"
    field = "cache_mib" if cache else "scratch_descriptor_pages"
    treatments = (0, 512) if cache else (2, 512)
    rows = [t["row"] for t in items]
    check([r["case"] for r in rows] == wire_order(suite), "incomplete paired schedule")
    same_pair(rows, required=True)
    check(len({r["digest"] for r in rows}) == 1 and
          len({r["info"]["scratch_device_pages"] for r in rows}) == 1, "changed workload or capacity")
    for item in items:
        verify(item)
        r = item["row"]
        check(r["LOAD"]["completed"] == 960000 and r["SET"]["samples"] == 144000 and
              r["info"]["checkpoints"] > 0 and r["info"]["commit_generations"] > 4 * 512 and
              r["reopened"] >= r["info"]["commit_generations"], "incomplete rotated log")
    out = []
    for i in range(0, len(rows), 2):
        a, b = sorted(items[i:i+2], key=lambda t: t["row"]["info"][field])
        check((a["row"]["info"][field], b["row"]["info"][field]) == treatments and
              ("commands" in a) == ("commands" in b), "unmatched treatments")
        out.append((a, b))
    return out


def report(items):
    comparisons = pairs(items)
    print("| Trial | Pages | Trace | GET p99 µs | RTT p99 µs | 8 KiB p99 µs | SET p99 µs | "
          "GET p99.9 ms | Worst second p99 ms | Late GETs | Missed seconds |")
    print("|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for item in items:
        r = item["row"]
        g, d = r["GET"], exact_deadlines(r)
        trace = "yes" if "commands" in item else "no"
        worst = max(w["p99_ns"] for w in r["windows"])
        print(f'| {r["rotation_trial"]} | {r["info"]["scratch_descriptor_pages"]} | {trace} | '
              f'{g["p99_ns"]/1000:,.1f} | {g["rtt_p99_ns"]/1000:,.1f} | '
              f'{r["GET_8192"]["p99_ns"]/1000:,.1f} | {r["SET"]["p99_ns"]/1000:,.1f} | '
              f'{g["p999_ns"]/1e6:,.3f} | {worst/1e6:,.3f} | {d["late"]:,} | {d["missed_seconds"]} |')
    print()
    print("| Two-page trial | 512-page trial | GET p99 change | SET p99 change | "
          "Total blocked GET time change | Changes in late GET count |")
    print("|---:|---:|---:|---:|---:|---:|")

    def change(a, b):
        return f"{100 * (b-a)/a:+.1f}%" if a else "n/a"

    for x, y in comparisons:
        a, b = x["row"], y["row"]
        print(f'| {a["rotation_trial"]} | {b["rotation_trial"]} | '
              f'{change(a["GET"]["p99_ns"], b["GET"]["p99_ns"])} | '
              f'{change(a["SET"]["p99_ns"], b["SET"]["p99_ns"])} | '
              f'{change(a["DISPATCH"]["blocked_ns"], b["DISPATCH"]["blocked_ns"])} | '
              f'{exact_deadlines(b)["late"]-exact_deadlines(a)["late"]:+,} |')
    print()
    print("| Trial | Descriptor count bounds | Late descriptors | Late data writes | "
          "Aligned / four | Foreground descriptor stages ≥1 ms | Prior SET share | "
          "Prior SET descriptor seconds |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    for item in items:
        if "commands" not in item:
            continue
        commands, t = item["commands"], item["tail"]
        starts, ends = [sum(o[k] for o in commands) for k in ("min_descriptors", "max_descriptors")]
        descriptors, data = [sum(o[k][0] for o in commands) for k in ("descriptor", "data")]
        slow = sum(o["stages"] for o in commands)
        overlap = concurrent(commands)
        low, high = t["stages"].get("descriptor", (0, 0))
        print(f'| {item["row"]["rotation_trial"]} | {starts:,}–{ends:,} | {descriptors:,} | '
              f'{data:,} | {overlap["aligned"]:,}/{overlap["four"]:,} | {slow:,} | '
              f'{100*t["writes"]/t["elapsed"]:.1f}% | {low/1e9:.3f}–{high/1e9:.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path)
    report(read(cli.parse_args().results))
