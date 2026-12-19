# SPDX-License-Identifier: BUSL-1.1
"""Follow queue recording through encrypted runs and their cold recoveries."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

from cycle_report import early_probe_order, overwrite_order
from durable_report import check
from early_probe_report import clock_gaps, inspect as verify_trial, phase
from group_probe_report import verify_runs
from queue_origins import inspect, check_peak


def series(overwrite):
    return overwrite_order(True) + overwrite_order() if overwrite else early_probe_order(True)


def collect(folder, overwrite=False):
    for case in series(overwrite):
        path = folder/case
        r = json.loads((path/"verified.json").read_text())
        capture = path/"origins.jsonl"
        r["origins"] = inspect(capture, r["windows"])
        r["origins_sha256"] = sha256(capture.read_bytes()).hexdigest()
        if overwrite and "schedule_ns" in r:
            r["clock_gaps"] = clock_gaps(r, path)
        yield r


def verify(rows, folder=None, overwrite=False):
    verify_runs(rows, series(overwrite), folder)
    for r in rows:
        _, marks = verify_trial(r)
        if overwrite:
            if "schedule_ns" in r:
                phase(r, folder/r["case"] if folder else None)
            info = r["info"]
            for o in info["owners"]:
                check(o["async_gets"] > 0 and
                      (o["probe_reads"] == 0) == bool(info["overwrite_cache_mib"]),
                      "unexpected probe read coverage")
        q = r["origins"]
        check(re.fullmatch(r"[a-f0-9]{64}", r["origins_sha256"]), "missing origin digest")
        check(q["wait"] == r["DISPATCH"]["blocked_ns"] and
              q["blocked"] == r["DISPATCH"]["after_set"] + r["DISPATCH"]["after_get"] and
              q["late"] == marks["late"] and
              (q["gets"], q["sets"], q["refused"], r["checked"]) == (816000, 144000, 0, 7820)
              and 0 <= q["solo_p99_ns"] <= q["replay_p99_ns"] <= q["p99_ns"] == r["GET"]["p99_ns"]
              and 0 <= q["solo_late"] <= q["replay_late"] <= q["late"]
              and q["late"]-q["solo_late"] <= q["blocked"]
              and 0 <= q["set_wait"] <= q["wait"] and 0 <= q["replay_wait"] <= q["wait"],
              "incorrect queue totals")
        read = q["peak"][4]
        check(0 <= read[0] < 960000, "peak outside trial")
        check_peak(q["peak"], 20, read[0]%20, read[2]//10**9+1, 16000)
        if folder:
            capture = folder/r["case"]/"origins.jsonl"
            check(q == inspect(capture, r["windows"]) and sha256(capture.read_bytes()).hexdigest()
                  == r["origins_sha256"], "changed queue recording")


def overwrite_table(rows):
    print("| Added read delay | Key cache | Hits | SET probes | GET reads | GET p99 ms | RTT p99 µs | "
          "SET p99 ms | Median second µs | Late GETs | Missed seconds |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        mode = "On" if r["info"]["overwrite_cache_mib"] else "Off"
        delay = "120 µs" if "schedule_ns" in r else "None"
        owners = r["info"]["owners"]
        hits, probes, reads = [sum(o[k] for o in owners) for k in ("overwrite_hits", "probe_reads", "async_gets")]
        median = sorted(w["p99_ns"] for w in r["windows"])[29]
        missed = sum(w["late"] > w["gets"]//100 for w in r["windows"])
        g = r["GET"]
        print(f'| {delay} | {mode} | {hits:,} | {probes:,} | {reads:,} | '
              f'{g["p99_ns"]/1e6:,.3f} | {g["rtt_p99_ns"]/1e3:,.1f} | '
              f'{r["SET"]["p99_ns"]/1e6:,.3f} | {median/1e3:,.1f} | {r["origins"]["late"]:,} | {missed} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--logs", type=Path)
    cli.add_argument("--overwrite", action="store_true", help="compare the exact-key cache at both read delays")
    args = cli.parse_args()
    rows = (list(collect(args.collect, args.overwrite)) if args.collect else
            list(map(json.loads, args.results.read_text().splitlines())))
    verify(rows, args.collect or args.logs, args.overwrite)
    if args.overwrite and not args.collect:
        overwrite_table(rows)
        raise SystemExit(0)
    for r in rows:
        if args.collect:
            print(json.dumps(r, separators=(",", ":")))
        else:
            q = r["origins"]
            print(r["case"], q["p99_ns"], q["replay_p99_ns"], q["solo_p99_ns"],
                  q["late"], q["replay_late"], q["solo_late"], q["peak"])
