# SPDX-License-Identifier: BUSL-1.1
"""Compare socket placement with unchanged routing, storage and offered load."""
import argparse
import json
from pathlib import Path

from durable_report import check
from route_report import load, verify

ORDER = [f"accept-{n}-{mix}-{mode}-{policy}" for n in (2, 4)
         for mix in ("uniform", "hot") for mode in ("plain", "trace")
         for policy in ("shared-1", "rotate-1", "rotate-2", "shared-2")]


def validate(row):
    verify(row)
    _, width, mix, mode, policy, repeat = row["case"].split("-")
    n, rotate = int(width), policy == "rotate"
    meta = row["info"]
    counts = meta["accepted"]
    check(meta["rotate_accept"] == int(rotate) and len(counts) == n and
          sum(counts) == 17 and min(counts) >= 0, "missing or wrong listener counts")
    check(row["ticks"] > 0 and row["hz"] > 0, "missing process CPU counters")
    if rotate:
        check(sorted(counts) == [16 // n] * (n - 1) + [16 // n + 1], "uneven rotation")
    if mode == "trace":
        t = row["trace"]
        polling = t["polling"]
        check(len(polling) == n and sum(p["gaps"] for p in polling) == t["gaps"], "poll counts")
        for p in polling:
            check(0 <= p["over_10ms"] <= p["gaps"] and
                  p["total_ns"] >= p["gaps"] * 250000 and
                  0 <= p["max_ns"] <= p["total_ns"] <= p["max_ns"] * p["gaps"] and
                  bool(p["over_10ms"]) == (p["max_ns"] > 10**7), "poll interval bounds")
        windows = t["windows"]
        check(len(windows) == 6 and
              sum(w["gets"] for w in windows) == row["GET"]["samples"] and
              sum(w["elapsed"] for w in windows) == row["GET_SUM"]["elapsed_ns"] and
              sum(w["late"] for w in windows) ==
              sum(t["groups"][k]["late"] for k in ("local_get", "remote_get")),
              "bad GET window totals")
        for w in windows:
            check(0 <= w["in_window"] <= 32000 and 0 <= w["late"] <= w["gets"] <= 32000
                  and w["p99"] > 0, "window bounds")
        for lane in t["lanes"]:
            item = lane["later_start"]
            if item:
                check(2000 <= item["seq"] < 11999 and not item["ns"]["blocked"] and
                      sum(item["ns"].values()) == item["elapsed"] > 500000,
                      "invalid later chain")
        # The preload socket is the only unmarked connection. Exactly
        # one destination has no untraced forwards, identifying its origin.
        extra = [s["forwarded"] - f for s, f in zip(meta["owners"], t["forwarded"])]
        preload = extra.index(0)
        origins = [lane["origin"] for lane in t["lanes"]]
        check([origins.count(i) + int(preload == i) for i in range(n)] == counts,
              "trace and listener disagree")
        if rotate:
            check(origins == [(preload + j + 1) % n for j in range(16)], "rotation order")


def report(rows):
    check([row["case"] for row in rows] == ORDER, "missing or reordered listener trials")
    print("| Case | Accepted per core | GET P50 | GET P99 | SET P99 | Dispatch P99 | RTT P99 | In window | Ops/s | CPU µs/op |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        validate(row)
        counts = " / ".join(map(str, row["info"]["accepted"]))
        g, s = row["GET"], row["SET"]
        times = [g["p50_ns"], g["p99_ns"], s["p99_ns"], g["dispatch_p99_ns"], g["rtt_p99_ns"]]
        cpu = row["ticks"] * 1e6 / row["hz"] / (192000 + 4096)
        rate = 192000 * 1e9 / (6e9 + row["LOAD"]["drain_ns"])
        print(f"| {row['case'][7:]} | {counts} | " + " | ".join(f"{v / 1000:,.1f}" for v in times) +
              f" | {row['LOAD']['in_window']:,} | {rate:,.0f} | {cpu:.2f} |")


    print()
    print("| Traced run | First second | Second | Third | Fourth | Fifth | Sixth | Lanes with a new chain after 1 s |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for row in rows:
        if "trace" in row:
            t = row["trace"]
            times = " | ".join(f"{w['p99']/1000:,.1f}" for w in t["windows"])
            later = sum(lane["later_start"] is not None for lane in t["lanes"])
            print(f"| {row['case'][7:]} | {times} | {later} |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    if args.source.is_dir():
        rows = [load(args.source / case) for case in ORDER]
    else:
        rows = [json.loads(line) for line in args.source.read_text().splitlines()]
    report(rows)
    if args.save:
        with args.save.open("x") as f:
            for row in rows:
                print(json.dumps(row, separators=(",", ":")), file=f)
