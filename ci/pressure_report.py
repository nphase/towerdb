# SPDX-License-Identifier: BUSL-1.1
"""Measure overlap with checkpoint work within one local monotonic clock domain."""
import argparse
from bisect import bisect_right
import json
from pathlib import Path

from durable_report import check
from stall_report import parse, summarize, loopback_intervals

ORDER = [f"pressure-{trace}-{mix}-{condition}" for trace in ("plain", "trace")
         for mix in ("uniform", "hot") for condition in ("roomy-1", "clean-1", "clean-2", "roomy-2")]


def maintenance(log):
    slices, count = [], None
    for line in log.splitlines():
        if line.startswith("MAINT "):
            start, end, copying, switched = map(int, line.split()[1:])
            check(count is None and 0 < start <= end and (not slices or slices[-1][1] <= start),
                  "unordered maintenance")
            check(0 <= switched <= copying <= 1, "invalid checkpoint")
            slices.append((start, end, copying, switched))
        if line.startswith("MAINT_END "):
            check(count is None, "duplicate maintenance count")
            count = int(line.split()[1])
    check(count == len(slices), "missing maintenance records")
    return slices


def overlap(intervals):
    # Prefix sums give two searches per request even when it spans many slices.
    starts, prefix = [], [0]
    for a, b in intervals:
        starts.append(a)
        prefix.append(prefix[-1] + b - a)

    def through(t):
        i = bisect_right(starts, t)
        return prefix[i] - max(0, intervals[i-1][1] - t) if i else 0

    return lambda a, b: through(b) - through(a)


def measure(client, log):
    rows, gaps, stats = parse(client, log)
    data = summarize(rows, gaps, stats)
    intervals = loopback_intervals(client, rows, data["onset"])
    base = int(next(line.split()[1] for line in client.splitlines() if line.startswith("LOOPBACK_START ")))
    end = base + max(r.finish for r in rows)
    slices = maintenance(log)
    copies = [(a, b) for a, b, copy, _ in slices if copy]
    cover = overlap(copies)
    get = [cover(base + r.sent, base + r.finish) for r in rows if r.op == "GET"]
    pauses = [(max(a, base), min(b, end)) for a, b in gaps if a < end and b > base]
    first = data["onset"]
    start = base + first["scheduled"] + first["dispatch"] if first else 0
    return dict(paired=len(rows), gap_ns=sum(b-a for a, b in pauses),
                gap_copy_ns=sum(cover(a, b) for a, b in pauses), copy_ns=cover(base, end),
                copy_slices=len(copies), switches=sum(s[3] for s in slices),
                copy_get_ns=sum(get), copy_gets=sum(x > 0 for x in get),
                onset=first, onset_intervals=intervals["onset_ns"],
                onset_copy_ns=cover(start, start + first["rtt"]) if first else 0,
                max_block_ns=data["max_block_ns"])


def read(path):
    row = json.loads((path / "result").read_text())
    client = (path / "client").read_text()
    log = (path / "server").read_text()
    for line in client.splitlines():
        key, *items = line.split()
        if key in ("LOOPBACK_START", "CLIENT"):
            continue
        if key.startswith("keys="):
            items.insert(0, key)
            key = "plan"
        check(key not in row, "duplicate record")
        row[key] = {k: int(v) for k, v in (f.split("=") for f in items)}
    if "-trace-" in path.name:
        row["trace"] = measure(client, log)
    else:
        check("CLIENT " not in client and "TRACE_END " not in log, "unexpected trace")
    return row


def report(rows):
    check(len(rows) == len(ORDER), "incomplete comparison")
    print("| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches | Copy ms | GET RTT overlap | Poll gap overlap |")
    print("|---|" + "---:|" * 11)
    for name, row in zip(ORDER, rows):
        _, mode, mix, size, _ = name.split("-")
        info, load = row["info"], row["LOAD"]
        plan = dict(keys=4096, value_bytes=8192, clients=16, rate=32000, seconds=2)
        if mix == "hot":
            plan.update(hot_keys=128, hot_percent=90)
        check(row["case"] == name and row["plan"] == plan and row["checked"] == 4096, "workload or recovery")
        expected = dict(durability="durable", shards=1, reactor=1, keys=4096, cache_mib=4,
                        read_depth=8, profile_get=0, poll_us=0, overlap_reads=1, async_writes=1,
                        group_sets=1, yield_reads=0, work_budgets=0, rejected_commands=0,
                        reactor_queue_depth=0, async_commits=13678)
        check(all(info[k] == v for k, v in expected.items()), "server or publication")
        check(0 < info["async_gets"] <= 54418 and 0 <= info["reactor_queue_peak"] <= 16 and
              0 < info["async_read_peak"] <= 8, "queue metrics")
        check(info["checkpoints"] >= 0 and (info["checkpoints"] > 0) == (size == "clean") and
              info["commit_generations"] >= 13678 + info["checkpoints"] and
              info["pages_written"] >= 54712 + info["checkpoints"], "checkpoint control")
        check(load["completed"] == 64000 and 0 <= load["in_window"] <= 64000 and load["drain_ns"] >= 0
              and (load["in_window"] == 64000) == (load["drain_ns"] == 0), "completed replies")
        check(row["elapsed_ns"] >= 2*10**9 + load["drain_ns"] and min(row["ticks"], row["hz"]) > 0,
              "process metrics")
        for op, count in (("GET", 54418), ("SET", 9582)):
            data, sums = row[op], row[op + "_SUM"]
            check(data["samples"] == count and 0 < data["rtt_p99_ns"] <= data["p99_ns"] <= data["p999_ns"]
                  and sums["elapsed_ns"] == sums["dispatch_ns"] + sums["rtt_ns"], "client accounting")
        check(row["DISPATCH"]["blocked_ns"] + row["DISPATCH"]["other_ns"] == row["GET_SUM"]["dispatch_ns"],
              "GET dispatch")
        check(("trace" in row) == (mode == "trace"), "trace mode")
        extra = ["—"] * 3
        if mode == "trace":
            t = row["trace"]
            check(t["paired"] == 64000 and t["switches"] == info["checkpoints"] and
                  0 <= t["copy_ns"] <= 2*10**9 + load["drain_ns"] and
                  0 <= t["gap_copy_ns"] <= min(t["gap_ns"], t["copy_ns"]) and
                  0 <= t["copy_get_ns"] <= row["GET_SUM"]["rtt_ns"] and
                  0 <= t["copy_gets"] <= 54418, "timing bounds")
            check((t["copy_ns"] > 0) == (t["copy_slices"] > 0) == (size == "clean") and
                  (t["copy_get_ns"] > 0) == (t["copy_gets"] > 0) == (size == "clean"), "copy intervals")
            if t["onset"]:
                check(t["onset"]["rtt"] + t["onset"]["dispatch"] == sum(t["onset_intervals"].values())
                      and 0 <= t["onset_copy_ns"] <= t["onset"]["rtt"], "onset accounting")
            extra = [f"{t['copy_ns']/1e6:,.1f}", f"{t['copy_get_ns']/row['GET_SUM']['rtt_ns']:.1%}",
                     f"{t['gap_copy_ns']/t['gap_ns']:.1%}" if t["gap_ns"] else "—"]
        cpu = row["ticks"] * 1e6 / row["hz"] / 68096
        rate = 64000 / (2 + load["drain_ns"]/1e9)
        cells = [name.removeprefix("pressure-"), f"{row['GET']['p99_ns']/1000:,.1f}",
                 f"{row['GET']['p999_ns']/1000:,.1f}", f"{row['SET']['p99_ns']/1000:,.1f}",
                 f"{row['GET']['rtt_p99_ns']/1000:,.1f}", f"{load['in_window']:,}", f"{rate:,.0f}",
                 f"{cpu:.2f}", str(info["checkpoints"]), *extra]
        print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    args = cli.parse_args()
    rows = ([read(args.input / name) for name in ORDER] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    report(rows)
    if args.save:
        args.save.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows))
