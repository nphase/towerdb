# SPDX-License-Identifier: BUSL-1.1
"""Report all four local trials with and without a pre-poll send pass."""
import argparse
import json
from pathlib import Path

from admission_report import exact_deadlines
from cycle_report import reply_order, validate
from durable_report import check


def collect(folder, light):
    for case in reply_order(light):
        result = json.loads((folder/case/"verified").read_text())
        check(result["case"] == case, "wrong result path")
        yield result


def report(rows):
    light = [r["case"] for r in rows] == reply_order(True)
    check(light or [r["case"] for r in rows] == reply_order(), "incomplete send comparison")
    check(len({r["digest"] for r in rows}) == 1, "different final versions")
    print("| Run | Early | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | In window | "
          "Local sends | Forwarded sends | Partial | Cleaner commits |")
    print("|---:|---|"+"---:|"*9)
    for i, row in enumerate(rows, 1):
        validate(row)
        m = row["info"]
        check(row["LOAD"]["completed"] == (24000 if light else 96000) and not row["CAPACITY"]["refused"]
              and m["checkpoints"] > 0 and row["checked"] == 7820, "incomplete recovery or load")
        local, forwarded, partial = [sum(o[k] for o in m["owners"]) for k in
                                     ("early_local", "early_forwarded", "early_partial")]
        mode = "yes" if m["early_replies"] else "no"
        print(f'| {i} | {mode} | {row["GET"]["p99_ns"]/1e6:,.3f} | '
              f'{row["GET"]["rtt_p99_ns"]/1e6:,.3f} | {row["SET"]["p99_ns"]/1e6:,.3f} | '
              f'{exact_deadlines(row)["late"]:,} | {row["LOAD"]["in_window"]:,} | '
              f'{local:,} | {forwarded:,} | {partial:,} | {m["checkpoints"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--collect", type=Path)
    mode.add_argument("--results", type=Path)
    cli.add_argument("--light", action="store_true", help="collect the 4,000/s comparison")
    args = cli.parse_args()
    if args.light and not args.collect:
        cli.error("--light requires --collect")
    if args.collect:
        for r in collect(args.collect, args.light):
            validate(r)
            print(json.dumps(r, separators=(",", ":")))
    else:
        report(list(map(json.loads, args.results.read_text().splitlines())))
