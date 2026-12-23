# SPDX-License-Identifier: BUSL-1.1
"""Check and summarize the promise and reusable reply slot comparison."""
import argparse
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import sys

from cycle_ledger import expires, layout, requests
from durable_report import check

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from stream_check import verify

ARMS = ("promise", "slot", "slot", "promise")
KEYS = 7820


@lru_cache(maxsize=2)
def schedule(commands):
    versions = [0]*KEYS
    destinations = [0]*4
    owners = layout(KEYS)
    # Each preload worker sends groups of seven keys to one owner at a time.
    # Its socket can be accepted by any owner. Use extrema across placements.
    batches = [[(owners[worker::8].count(i)+6)//7 for i in range(4)] for worker in range(8)]
    lanes = [[0]*4 for _ in range(20)]
    for n, (key, write) in enumerate(requests(KEYS, commands), 1):
        if write:
            versions[key] = n
        destinations[owners[key]] += 1
        lanes[(n-1)%20][owners[key]] += 1
    digest = hashlib.sha256(b"".join(v.to_bytes(8, "little") for v in versions)).hexdigest()
    groups = batches if commands == 96000 else batches+lanes
    low = sum(sum(g)-max(g) for g in groups)
    high = sum(sum(g)-min(g) for g in groups)
    extra = commands if commands == 96000 else 0
    return digest, sum(map(expires, versions)), destinations, (extra+low, extra+high)


def validate(row):
    phase, arm = row["phase"], row["arm"]
    check(arm in ARMS and phase in ("meter", "timed", "next"), "unknown comparison")
    check(row["rejected"] == row["refused"] == 0, "refused commands")
    enabled = arm == "slot"
    if phase == "meter":
        # Two warmup pipelines, two measured series, and three seed SETs.
        check(row["forwarded"] == 2*129*12+3 and row["slots"] == int(enabled), "meter coverage")
        for name in ("missing", "present"):
            m = row[name]
            check(m["gets"] == 1536 and 0 <= m["cross"] <= m["frees"] and m["calls"] > 0 and
                  0 <= m["wide_cross"] <= m["cross"] and m["wide_cross"] <= m["wide"] <= m["calls"]
                  and 0 <= m["cross_bytes"] and 0 < m["bytes"], "invalid allocation counts")
        return
    forced = phase == "next"
    count = 96000 if forced else 24000
    reads = count*17//20
    digest, expired, destinations, (low, high) = schedule(count)
    check(row["seconds"] == 6 and row["commands"] == count and row["checkpoints"] > 0 and
          row["checked"] == KEYS and row["expired"] == expired and row["persistent"] == KEYS-expired
          and row["digest"] == digest and row["reopened_slots"] == 0, "load or recovery mismatch")
    # All eight preload sockets and every timed socket forward at least once.
    check(row["slots"] == enabled*(8 + (80 if forced else 20)), "wrong number of slots")
    check(low <= row["forwarded"] <= high and forced == ("routing" in row), "wrong routing")
    if forced:
        routes = dict(gets=reads, sets=count-reads, **{f"to{i}": n for i, n in enumerate(destinations)})
        check(row["routing"] == dict(mode="next", sockets=80, forwarded=routes) and
              row["forwarded"] >= count, "wrong forwarded commands")
    d, t = row["deadlines"], row["timing"]
    # A bin that straddles 250 us can round an exact pass up to 250,111 ns.
    check((row["get_p99_ns"] < 250000) == d["meets_get_p99"] or
          (d["meets_get_p99"] and 250000 <= row["get_p99_ns"] <= 250111), "GET p99 contradicts counts")
    check(d["gets"] == reads and d["target_ns"] == 250000 and d["allowed_late"] == reads//100
          and 0 <= d["late"] == row["late_gets"] <= reads and
          d["meets_get_p99"] == (d["late"] <= reads//100)
          and 0 <= d["missed_seconds"] <= 6 and 0 <= d["final_backlog"] <= row["peak_backlog"] <= count,
          "invalid deadlines")
    check(0 < max(t["rtt_p99_ns"], t["dispatch_p99_ns"]) <= row["get_p99_ns"] <= row["get_p999_ns"]
          and t["dispatch_ns"] == t["other_ns"]+t["blocked_ns"] and 0 <= t["blocked_ns"] <= t["dispatch_ns"],
          "inconsistent GET timing")


def collect(root):
    for suite, runs in (("reply-slots", 8), ("reply-slots-next", 4)):
        for i in range(1, runs+1):
            path = root/suite/str(i)
            row = json.loads((path/"result").read_text())
            if row["phase"] != "meter":
                for k, v in verify(path/"client", deadlines=True, timing=True).items():
                    if k != "checked":
                        check(row[k] == v, "client stream differs from recorded run")
            yield row


def validate_suite(rows):
    check([(r["phase"], r["arm"]) for r in rows] ==
          [(phase, arm) for phase in ("meter", "timed", "next") for arm in ARMS], "incomplete comparison")
    for row in rows:
        validate(row)


def report(rows):
    validate_suite(rows)
    print("| Path | Miss calls | Hit calls | Miss bytes | Hit bytes | 8 KiB replies freed on another thread |")
    print("|---|---:|---:|---:|---:|---:|")
    for r in rows[:4]:
        a, b = r["missing"], r["present"]
        print(f'| {r["arm"]} | {a["calls"]:,} | {b["calls"]:,} | {a["bytes"]:,} | '
              f'{b["bytes"]:,} | {b["wide_cross"]:,} |')
    print()
    print("| Rate/s | Path | Slots | GET p99 ms | GET RTT p99 ms | SET p99 ms | Late GETs | In window |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|")
    for r in rows[4:]:
        d = r["deadlines"]
        print(f'| {r["commands"]//6:,} | {r["arm"]} | {r["slots"]} | {r["get_p99_ns"]/1e6:,.3f} | '
              f'{r["timing"]["rtt_p99_ns"]/1e6:,.3f} | {d["set_p99_ns"]/1e6:,.3f} | '
              f'{d["late"]:,} | {r["commands"]-d["final_backlog"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    inputs = cli.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--collect", type=Path)
    inputs.add_argument("--results", type=Path)
    args = cli.parse_args()
    if args.collect:
        runs = list(collect(args.collect))
        validate_suite(runs)
        for run in runs:
            print(json.dumps(run, separators=(",", ":")))
    else:
        report(list(map(json.loads, args.results.read_text().splitlines())))
