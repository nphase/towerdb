# SPDX-License-Identifier: BUSL-1.1
"""Reconcile logical GETs with actual SPDK target transfers and cold recovery."""
import argparse
import json
from pathlib import Path

from dispatch_report import windows
from durable_report import check
from fill_report import check_capacity, read

SUITES = (("four", 1, 120), ("four", 8, 120), ("four", 128, 120), ("four", 0, 120),
          ("four", 1, 0), ("native", 1, 120), ("seastar", 1, 120), ("idle", 1, 120))


def order():
    for runtime, hot, delay in SUITES:
        arms = ("N1", "S1", "S2", "N2") if (runtime, hot, delay) in (SUITES[0], SUITES[2], SUITES[5], SUITES[7]) else (
            "S1", "N1", "N2", "S2")
        for arm in arms:
            yield f"shared-{runtime}-{hot}-{delay}-{arm}"


def validate(r):
    suite, runtime, skew, delay, arm = r["case"].split("-")
    sector = {"shared": 0, "sectors512": 512, "sectors4096": 4096}[suite]
    n = 4 if runtime == "four" else 1
    enabled = arm.startswith("S")
    m = r["info"]
    expected = dict(shards=n, durability="durable", ring=1, cache_mib=0, keys=2048, checkpoints=0,
                    read_depth=8, storage_refusals=0, rejected_commands=0, async_writes=1, async_probes=1,
                    work_budgets=1, group_sets=1, poll_us=250 if runtime in ("four", "native") else 0,
                    share_gets=int(enabled and not sector),
                    seastar=int(runtime == "seastar"))
    if sector:
        expected["sector_gets"] = int(enabled)
    check(all(m[k] == v for k, v in expected.items()), "changed server settings")
    owners = m["owners"]
    check(len(owners) == n and [o["keys"] for o in owners] == ([502, 508, 531, 507] if n == 4 else [2048]),
          "owner populations")
    hot = int(skew)
    sets, refused = check_capacity(r, 2048, "hot" if hot else "uniform", False, 54418,
                                   poll_workers=2, schedule=(16000, 4, 54418), hot_keys=hot)
    windows(r)
    check(not refused and sets == 9582 and r["client_cpu_ns"] > 0
          and r["elapsed_ns"] >= 4_000_000_000 + r["LOAD"]["drain_ns"], "client totals")
    check(("GET_HOT" in r) == ("GET_COLD" in r) == bool(hot) and
          (not hot or r["GET_HOT"]["samples"] == 49042), "wrong hot schedule")
    issued = shared = probes = trimmed_bytes = 0
    for o in owners:
        check(("shared_gets" in o) == ("shared_get_pages" in o) == (enabled and not sector) and
              all(type(v) is int and v >= 0 for v in o.values()) and not o["joined_sets"]
              and o["probe_reads"] + o["keys"] == o["async_commits"], "wrong publication counts")
        trimmed = o["async_gets"] if sector == 512 and enabled else 0
        for field in ("get_sector_bytes", "trimmed_gets", "get_bytes_saved"):
            check((field in o) == bool(enabled and sector), "unexpected sector fields")
        if enabled and sector:
            check(o["get_sector_bytes"] == sector and o["trimmed_gets"] == trimmed
                  and o["get_bytes_saved"] == 3584*trimmed, "incorrect sector accounting")
            trimmed_bytes += o["get_bytes_saved"]
        saved = o.get("shared_gets", 0)
        check(saved <= 7 * o["async_gets"] and o.get("shared_get_pages", 0) == 3*saved,
              "unbounded GET sharing")
        shared += saved
        issued += o["async_gets"]
        probes += o["probe_reads"]
    check(issued + shared == 54418 and probes == sets, "missing reads")
    total = sets + 2048
    # Every GET or overwrite probe covers three logical pages. Every
    # SET writes its three pages and a separate one-page descriptor.
    reads = issued + probes
    check(r["pages"] == dict(pages_read=3*reads, pages_written=4*total, commit_generations=total)
          and r["device"] == dict(bytes_read=3*reads*4096-trimmed_bytes, num_read_ops=reads,
                                  bytes_written=4*total*4096, num_write_ops=2*total), "physical I/O mismatch")
    check(r["markers"] == n and m["commit_generations"] == n+total and r["reopened"] == 2*n+total
          and r["seastar_reopen"] == (runtime in ("native", "idle")), "missing restart or marker")
    return trimmed_bytes if sector else shared


def table(rows):
    yield "| Runtime | Hot keys | Added µs | Run | Reads saved | Device reads | GET p50 µs | GET p99 ms | RTT p99 ms | Late GETs | Peak backlog |"
    yield "| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    for r in rows:
        _, runtime, hot, delay, arm = r["case"].split("-")
        g = r["GET"]
        late = sum(w["late"] for w in r["windows"])
        peak = max(w["backlog"] for w in r["windows"])
        yield (f"| {runtime} | {hot} | {delay} | {arm} | {validate(r):,} | {r['device']['num_read_ops']:,} | "
               f"{g['p50_ns']/1000:,.1f} | {g['p99_ns']/1e6:,.3f} | {g['rtt_p99_ns']/1e6:,.3f} | "
               f"{late:,} | {peak:,} |")


def load(path, schedule=order):
    rows = list(map(json.loads, path.read_text().splitlines()))
    check([r["case"] for r in rows] == list(schedule()), "missing or reordered trials")
    for r in rows:
        validate(r)
    for i in range(0, len(rows), 4):
        base = rows[i]
        for r in rows[i+1:i+4]:
            check(r["plan"] == base["plan"] and r["device"]["bytes_written"] == base["device"]["bytes_written"]
                  and all(a[k] == b[k] for a, b in zip(r["windows"], base["windows"], strict=True)
                          for k in ("gets", "sets")), "different load or physical writes")
            for a, b in zip(r["info"]["owners"], base["info"]["owners"], strict=True):
                check(a["async_gets"] + a.get("shared_gets", 0) == b["async_gets"] + b.get("shared_gets", 0)
                      and a["probe_reads"] == b["probe_reads"], "different owner load")
    return rows


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    source.add_argument("--order", action="store_true")
    args = cli.parse_args()
    if args.collect:
        for name in order():
            row = read(args.collect/name)
            validate(row)
            print(json.dumps(row, separators=(",", ":"), sort_keys=True))
    elif args.order:
        print(*(name.removeprefix("shared-") for name in order()))
    else:
        print("\n".join(table(load(args.results))))
