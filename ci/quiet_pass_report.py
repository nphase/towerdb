# SPDX-License-Identifier: BUSL-1.1
"""Recheck both recoveries and render the explicit checkpoint comparisons."""
import argparse
from pathlib import Path

from reclaim_reads_report import compare


def trials(root):
    cut = compare(root/"lap-cut", "PA", settled=True, post_cleanup="cut")
    full = compare(root/"lap-turnover", "APPA", settled=True, post_cleanup="full")
    full.extend(compare(root/"lap-minute", "PA", settled=True, post_cleanup="full"))
    return cut, full


def tables(cut, full):
    yield "| Cut | Durable SETs | Initial pages | New generations | Written KiB | Pages freed | Checks per scan |"
    yield "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in cut:
        p = r["pass"]
        yield (f"| {r['trial']} | {r['sets']:,} | {p['pages']:,} | {p['generations']:,} | "
               f"{p['written']//1024:,} | {p['released']:,} | {p['checked']:,} |")
    yield ""
    yield "| Keys | Run | GET p99 ms | SET p99 ms | Late GETs | GET p99 without prior waits (ms) | Write ratio at rest | With full pass |"
    yield "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in full:
        wait = r["no_prior_wait"]
        # Round the lower bound down and the upper bound up to 10 us.
        low = wait["p99_lower_ns"]//10000
        high = (wait["p99_upper_ns"]+9999)//10000
        yield (f"| {r['keys']:,} | {r['trial']} | {r['p99_ms']:,.2f} | {r['set_p99_ms']:,.2f} | "
               f"{r['late']:,} | {low/100:,.2f}–{high/100:,.2f} | "
               f"{r['controller_write_ratio']:.2f}× | {r['pass']['total_ratio']:.2f}× |")
    yield ""
    yield "| Keys | Run | Freed pages | Live pages moved | Descriptors | Extra MiB | Written per byte freed | Observed by (s) |"
    yield "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in full:
        p = r["pass"]
        yield (f"| {r['keys']:,} | {r['trial']} | {p['released']:,} | {p['pages']-p['released']:,} | "
               f"{p['generations']:,} | {p['written']/2**20:,.2f} | "
               f"{p['bytes_per_reclaimed_byte']:.2f}× | {p['observed_ms']/1000:.2f} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    print("\n".join(tables(*trials(cli.parse_args().root))))
