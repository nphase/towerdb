# SPDX-License-Identifier: BUSL-1.1
"""Follow queue recording through four encrypted runs and their cold recoveries."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

from cycle_report import early_probe_order
from durable_report import check
from early_probe_report import inspect as verify_trial
from group_probe_report import verify_runs
from queue_origins import inspect, check_peak


def collect(folder):
    for case in early_probe_order(True):
        path = folder/case
        r = json.loads((path/"verified.json").read_text())
        capture = path/"origins.jsonl"
        r["origins"] = inspect(capture, r["windows"])
        r["origins_sha256"] = sha256(capture.read_bytes()).hexdigest()
        yield r


def verify(rows, folder=None):
    verify_runs(rows, early_probe_order(True), folder)
    for r in rows:
        _, marks = verify_trial(r)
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


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    source = cli.add_mutually_exclusive_group(required=True)
    source.add_argument("--collect", type=Path)
    source.add_argument("--results", type=Path)
    cli.add_argument("--logs", type=Path)
    args = cli.parse_args()
    rows = (list(collect(args.collect)) if args.collect else
            list(map(json.loads, args.results.read_text().splitlines())))
    verify(rows, args.collect or args.logs)
    for r in rows:
        if args.collect:
            print(json.dumps(r, separators=(",", ":")))
        else:
            q = r["origins"]
            print(r["case"], q["p99_ns"], q["replay_p99_ns"], q["solo_p99_ns"],
                  q["late"], q["replay_late"], q["solo_late"], q["peak"])
