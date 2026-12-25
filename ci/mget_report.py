# SPDX-License-Identifier: BUSL-1.1
"""Check MGET timing, the independent schedule, and recovery."""
import argparse
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import sys

from cycle_ledger import layout, requests, width
from cycle_report import array_sector_order, mget_order, paired_mget_order, validate
from durable_report import check
from fill_report import read

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from stream_check import DeadlineCounts

PERIOD = 10_000_000
SAMPLES = 1200


@lru_cache(maxsize=3)
def groups(paired=False):
    # Keep version zero for the entire 12 s. No synchronization assumption
    # is needed between the array verification and the other clients.
    writes = {i for i, change in requests(7820, 12*16000) if change}
    owners = layout(7820)
    size = 7 if paired else 16
    arrays = [[i for i, s in enumerate(owners)
               if s == owner and width(i) == 2 and i not in writes][:size] for owner in range(4)]
    check(all(len(a) == size for a in arrays), "insufficient stable 8 KiB keys")
    return arrays


def watch_duration(arrays, drain_ns):
    return max(SAMPLES*PERIOD + drain_ns, (SAMPLES-1)*PERIOD + arrays["times"][-1][1])


def check_array_ranges(row):
    # Check the schedule independently of the runner's option parser.
    trim = array_sector_order().index(row["case"]) in (1,2)
    info = row["info"]
    check(info["sector_gets"]==trim and info["async_mget"]==1, "wrong live policy")
    for o in info["owners"]:
        # Each 8 KiB value occupies three pages. Packed offsets and the
        # conservative end hint determine which sectors can be skipped.
        reads,t = o["mget_reads"],o["mget_trimmed_reads"]
        saved = o["mget_bytes_saved"]
        check(o.get("get_sector_bytes") == (512 if trim else None) and
              all(type(n) is int for n in (reads,t,saved,o["mget_read_bytes"])) and
              reads==7*(SAMPLES//4) and 0<=t<=reads and bool(t)==trim and saved%512==0 and
              512*t<=saved<=3584*t and o["mget_read_bytes"]+saved==12288*reads,
              "wrong live array volume")


def inspect(row, logs=None):
    validate(row)
    if row["case"] in array_sector_order():
        check_array_ranges(row)
    data = row["arrays"]
    paired = row["case"] in paired_mget_order() + array_sector_order()
    check(data["ids"] == groups(paired) and data["cpu"] == 3 and data["cpu_ns"] > 0, "MGET client")
    times = data["times"]
    check(len(times) == SAMPLES, "incomplete MGET schedule")
    finish = 0
    for sent, done in times:
        check(0 <= sent < done and sent >= finish-PERIOD, "MGET order")
        finish = done
    check((SAMPLES-1)*PERIOD + finish <= row["elapsed_ns"], "MGET outside trial")
    info = row["info"]
    count = 0
    for o in info["owners"]:
        for k in ("mgets", "mget_reads", "mget_collisions", "mget_shared", "gets_during_mget"):
            check((k in o) == bool(info["async_mget"]), "wrong MGET path")
        if paired:
            check(o.get("mget_paired") == (SAMPLES//4 if info["async_mget"] else None),
                  "paired read coverage")
        if info["async_mget"]:
            check(o["mgets"] == SAMPLES//4 and o["mget_reads"] == (7 if paired else 16)*o["mgets"] and
                  o["mget_collisions"] == o["mget_shared"] == 0, "MGET coverage")
            count += o["gets_during_mget"]
    check(count <= row["GET"]["samples"], "overlap count")
    hashes = row["sha256"]
    check(set(hashes) == {"client", "arrays", "towerd", "latency"} and
          all(re.fullmatch(r"[a-f0-9]{64}", s) for s in hashes.values()), "invalid hashes")
    raw = (json.dumps(times)+"\n").encode()
    check(hashlib.sha256(raw).hexdigest() == hashes["arrays"], "changed MGET times")
    if logs:
        path = logs/row["case"]
        measured = read(path)
        versions = measured.pop("VERSIONS")
        check(len(versions) == 7820 and
              hashlib.sha256(b"".join(versions[f"k{i}"].to_bytes(8, "little")
                                       for i in range(7820))).hexdigest() == row["digest"],
              "version log mismatch")
        check(all(row[k] == v for k, v in measured.items()) and
              (path/"arrays").read_bytes() == raw and
              hashlib.sha256((path/"client").read_bytes()).hexdigest() == hashes["client"],
              "inconsistent logs")
    windows = DeadlineCounts()
    for w in row["windows"]:
        windows.add(w)
    summary = windows.summary(row["GET"])
    check(summary["late"] == sum(row["GET_LATE"][k] for k in
                                 ("both", "dispatch_only", "rtt_only", "combined")), "deadline mismatch")
    return summary, count, sorted(t[1] for t in times)[SAMPLES*99//100-1]


def report(rows, logs=None):
    check([r["case"] for r in rows] == mget_order(), "unexpected trial sequence")
    for k in ("towerd", "latency", "client", "arrays"):
        check(len({r["sha256"][k] for r in rows}) == (1 if k in ("towerd", "latency") else len(rows)),
              "changed binaries or duplicate observations")
    print("| Path | GET p99 µs | Late GETs | Missed seconds | SET p99 µs | MGET p99 µs | "
          "GETs admitted during arrays | Refused SETs | Checked after restart |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        d, count, p99 = inspect(r, logs)
        label = "Async" if r["info"]["async_mget"] else "Inline"
        print(f'| {label} | {r["GET"]["p99_ns"]/1000:,.1f} | {d["late"]:,} | '
              f'{d["missed_seconds"]} | {r["SET"]["p99_ns"]/1000:,.1f} | {p99/1000:,.1f} | '
              f'{count:,} | {r["CAPACITY"]["refused"]:,} | {r["checked"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path, nargs="?")
    cli.add_argument("--collect", type=Path)
    cli.add_argument("--logs", type=Path)
    args = cli.parse_args()
    if args.collect:
        check(not args.results and not args.logs, "use --collect alone")
        for name in mget_order():
            print((args.collect/name/"verified.json").read_text().strip())
    else:
        check(args.results is not None, "expected results file")
        report([json.loads(s) for s in args.results.read_text().splitlines()], args.logs)
