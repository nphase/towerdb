# SPDX-License-Identifier: BUSL-1.1
"""Follow queue recording through encrypted runs and their cold recoveries."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

from cycle_report import early_probe_order, overwrite_order, probe_queue_order, publish_order
from durable_report import check
from early_probe_report import clock_gaps, inspect as verify_trial, phase
from group_probe_report import verify_runs
from queue_origins import inspect, check_peak


def series(overwrite, probe_queue=False):
    if probe_queue in ("publish", "publish-delay"):
        return publish_order(True) + (publish_order() if probe_queue == "publish" else [])
    if probe_queue:
        check(probe_queue in ("both", "delay"), "unknown queued read schedule")
        return probe_queue_order(True) + (probe_queue_order() if probe_queue == "both" else [])
    return overwrite_order(True) + overwrite_order() if overwrite else early_probe_order(True)


def collect(folder, overwrite=False, probe_queue=False):
    for case in series(overwrite, probe_queue):
        path = folder/case
        r = json.loads((path/"verified.json").read_text())
        capture = path/"origins.jsonl"
        r["origins"] = inspect(capture, r["windows"])
        r["origins_sha256"] = sha256(capture.read_bytes()).hexdigest()
        if (overwrite or probe_queue) and "schedule_ns" in r:
            r["clock_gaps"] = clock_gaps(r, path)
        yield r


def verify(rows, folder=None, overwrite=False, probe_queue=False):
    verify_runs(rows, series(overwrite, probe_queue), folder)
    for r in rows:
        _, marks = verify_trial(r)
        if (overwrite or probe_queue) and "schedule_ns" in r:
            phase(r, folder/r["case"] if folder else None)
        if overwrite:
            info = r["info"]
            for o in info["owners"]:
                check(o["async_gets"] > 0 and
                      (o["probe_reads"] == 0) == bool(info["overwrite_cache_mib"]),
                      "unexpected probe read coverage")
        if probe_queue:
            outstanding = 0
            for window in r["windows"]:
                check(0 <= window["backlog"] <= outstanding+window["gets"]+window["sets"],
                      "impossible backlog growth")
                outstanding = window["backlog"]
            check(outstanding == r["LOAD"]["completed"]-r["LOAD"]["in_window"]
                  and bool(outstanding) == bool(r["LOAD"]["drain_ns"]), "wrong final backlog")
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


def probe_queue_table(rows):
    print("| Added delay | Policy | Queued GETs started | Of which read storage | GET p99 ms | RTT p99 µs | "
          "No prior wait µs | SET p99 ms | Late GETs | Missed seconds |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        mode = "Probes" if r["info"]["queued_probe_gets"] else "Queued"
        delay = "120 µs" if r["case"] in probe_queue_order(True) else "None"
        started, reads = [sum(o.get(k, 0) for o in r["info"]["owners"])
                          for k in ("ring_queued_probe_gets", "ring_queued_probe_reads")]
        missed = sum(w["late"] > w["gets"]//100 for w in r["windows"])
        g, q = r["GET"], r["origins"]
        print(f'| {delay} | {mode} | {started:,} | {reads:,} | {g["p99_ns"]/1e6:,.3f} | '
              f'{g["rtt_p99_ns"]/1e3:,.1f} | {q["solo_p99_ns"]/1e3:,.1f} | '
              f'{r["SET"]["p99_ns"]/1e6:,.3f} | {q["late"]:,} | {missed} |')


def publish_table(rows):
    print("| Added delay | Policy | Groups started during GETs | Outstanding GETs | GET p99 ms | RTT p99 µs | "
          "No prior wait µs | SET p99 ms | Late GETs | Missed seconds |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        mode = "Overlap" if r["info"]["publish_during_gets"] else "Drain"
        delay = "120 µs" if r["case"] in publish_order(True) else "None"
        groups, reads = [sum(o.get(k, 0) for o in r["info"]["owners"])
                         for k in ("overlap_publications", "overlap_readers")]
        missed = sum(w["late"] > w["gets"]//100 for w in r["windows"])
        g, q = r["GET"], r["origins"]
        print(f'| {delay} | {mode} | {groups:,} | {reads:,} | {g["p99_ns"]/1e6:,.3f} | '
              f'{g["rtt_p99_ns"]/1e3:,.1f} | {q["solo_p99_ns"]/1e3:,.1f} | '
              f'{r["SET"]["p99_ns"]/1e6:,.3f} | {q["late"]:,} | {missed} |')


def publish_waits(rows):
    print("| Run | Blocked GETs | Wait s | Started by SET s | Wait left s | Replayed p99 ms | "
          "Late with no prior wait | Worst queue starts with | First service ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|---|---:|")
    for i, r in enumerate(rows, 1):
        q = r["origins"]
        first = q["peak"][2]
        op = {"S": "SET", "G": "GET"}[first[1]]
        print(f'| {i} | {q["blocked"]:,} | {q["wait"]/1e9:,.3f} | {q["set_wait"]/1e9:,.3f} | '
              f'{q["replay_wait"]/1e9:,.3f} | {q["replay_p99_ns"]/1e6:,.3f} | {q["solo_late"]:,} | '
              f'{op} | {(first[5]-first[3])/1e6:,.3f} |')


def service_gaps(rows):
    print("| Run | Longest prior command | Ready to send ms | Send to verified ms | "
          "Gap before send ms | Gap after send ms | Peak second by wait | Share of wait |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    for i, r in enumerate(rows, 1):
        q = r["origins"]
        _, op, _, ready, sent, finish = q["peak"][3]
        command = {"S": "SET", "G": "GET"}[op]
        def overlap(start, end):
            return max(max(0, min(b, end)-max(a, start)) for a, b in r["clock_gaps"])
        peak = max(r["windows"], key=lambda w: w["blocked_ns"])
        print(f'| {i} | {command} | {(sent-ready)/1e6:,.3f} | {(finish-sent)/1e6:,.3f} | '
              f'{overlap(ready, sent)/1e6:,.3f} | {overlap(sent, finish)/1e6:,.3f} | '
              f'{peak["second"]} | {100*peak["blocked_ns"]/q["wait"]:.1f}% |')


def backlog_table(rows):
    print("| Run | Peak due | Peak second | Due at end | Drain ms | Peak GET wait ms | "
          "Earlier commands | Longest earlier service ms | Largest sampler gap ms |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for i, r in enumerate(rows, 1):
        peak = max(r["windows"], key=lambda w: w["backlog"])
        gap = max(b-a for a, b in r["clock_gaps"])
        earlier, _, _, longest, read = r["origins"]["peak"]
        print(f'| {i} | {peak["backlog"]:,} | {peak["second"]} | {r["windows"][-1]["backlog"]:,} | '
              f'{r["LOAD"]["drain_ns"]/1e6:,.3f} | {(read[3]-read[2])/1e6:,.3f} | {earlier:,} | '
              f'{(longest[5]-longest[3])/1e6:,.3f} | {gap/1e6:,.3f} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--logs", type=Path)
    experiment = cli.add_mutually_exclusive_group()
    experiment.add_argument("--probe-queue", choices=("both", "delay", "publish", "publish-delay"),
                            help="compare queued reads or publication during GETs")
    experiment.add_argument("--overwrite", action="store_true", help="compare the exact-key cache at both read delays")
    args = cli.parse_args()
    rows = (list(collect(args.collect, args.overwrite, args.probe_queue)) if args.collect else
            list(map(json.loads, args.results.read_text().splitlines())))
    verify(rows, args.collect or args.logs, args.overwrite, args.probe_queue)
    if args.probe_queue and not args.collect:
        if args.probe_queue.startswith('publish'):
            publish_table(rows)
            print()
            publish_waits(rows)
            print()
            service_gaps(rows)
        else:
            probe_queue_table(rows)
        print()
        backlog_table(rows)
        raise SystemExit(0)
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
