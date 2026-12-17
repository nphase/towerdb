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


PAIRS = ("sync-1", "async-1", "async-2", "sync-2")
COPY = [f"copy-{mode}-{mix}-{size}-{choice}" for mode in ("plain", "trace")
        for mix in ("uniform", "hot") for size in ("clean", "roomy") for choice in PAIRS]
LOAD = [f"copy-{mode}-{mix}-clean-{choice}" for mode in ("steady", "long")
        for mix in ("uniform", "hot") for choice in PAIRS]


COST = [f"copy-cost-{mix}-clean-{choice}" for mix in ("uniform", "hot") for choice in PAIRS]


MIRRORS = [f"mirror-{mode}-{mix}-clean-{choice}" for mode in ("cost", "steady", "long")
           for mix in ("uniform", "hot") for choice in ("async-1", "defer-1", "defer-2", "async-2")]


SPARSE = [f"sparse-{mode}-{mix}-clean-{choice}" for mode in ("cost", "steady")
          for mix in ("uniform", "hot") for choice in ("scan-1", "skip-1", "skip-2", "scan-2")]


BURST = ["scan-1", "skip-1", "skip-2", "scan-2"]


def burst(rows):
    check([r["case"] for r in rows] == BURST, "burst order")
    print("| Run | Refusals | Burst ms | Min free | Skipped | Mirrored | Deferred | Shadow pages | Page writes |")
    print("|---|" + "---:|" * 8)
    for r in rows:
        c = {k.removeprefix("checkpoint_"): v for k, v in r.items()}
        skip = r["case"].startswith("skip-")
        check(r["checked"] == 512 and r["skip_empty"] == int(skip) and
              0 <= c["skipped_slots"] < 10240 and bool(c["skipped_slots"]) == skip and
              0 < c["read_peak"] <= 4, "burst coverage")
        check(r["set_ns"] > 0 and r["retries"] >= 0 and r["checkpoints"] == 1 and
              c["aborts"] == 0 and c["bank_pages"] == 8191 and 0 < c["min_free_pages"] <= 2047,
              "burst capacity")
        # Six full passes of single-lane SETs, then DEL and PEXPIRE.
        # DEL writes one data page and PEXPIRE rewrites the three-page value.
        # Initialization, the switch and both mutations each add a descriptor.
        check(c["published_pages"] == c["shadow_pages"] > 0 and
              4 * (6 * 512) + 1 + 3 + 4 + c["shadow_pages"] == r["pages_written"] and
              c["mirrored_records"] > 0 and c["deferred_records"] > 0 and
              3 * (c["mirrored_records"] + c["deferred_records"]) ==
              c["bank_pages"] - c["min_free_pages"] - 6144, "burst write balance")
        fields = ["min_free_pages", "skipped_slots", "mirrored_records", "deferred_records",
                  "shadow_pages", "pages_written"]
        print(f"| {r['case']} | {r['retries']} | {r['set_ns']/1e6:,.2f} | " +
              " | ".join(f"{c[k]:,}" for k in fields) + " |")


def costs(rows, mirrors, sparse=False):
    extra = " Deferred |" if mirrors else ""
    if sparse:
        extra += " Skipped |"
    print(f"| Run | Copied | Mirrored |{extra} Shadow pages | Retired | Published | Min free | Page writes | Engine WA |")
    print("|---|" + "---:|" * (8 + int(mirrors) + int(sparse)))
    for r in rows:
        info = r["info"]
        c = {k.removeprefix("checkpoint_"): v for k, v in info.items() if k.startswith("checkpoint_")}
        switches = info["checkpoints"]
        writes = 4096 + r["SET"]["samples"]
        minimum = 1 if r["plan"]["rate"] == 4500 else 5
        check(not c["aborts"] and switches >= minimum and c["bank_pages"] == 24575, "destination capacity")
        if mirrors:
            check(c["deferred_records"] >= 0 and
                  (c["deferred_records"] > 0) == (sparse or "-defer-" in r["case"]) and
                  c["mirrored_records"] + c["deferred_records"] <= writes, "foreground mutations")
        check(0 < c["min_free_pages"] <= c["bank_pages"] and
              0 < c["retired_pages"] <= switches * (c["bank_pages"] - c["min_free_pages"]),
              "minimum source headroom")
        check(0 < c["active_pages"] <= c["bank_pages"] and 0 < c["published_pages"] <= c["shadow_pages"]
              and 3*writes + c["published_pages"] - c["retired_pages"] == c["active_pages"],
              "active page balance")
        check(c["copied_records"] > 0 and c["mirrored_records"] > 0 and
              3 * (c["copied_records"] + c["mirrored_records"]) == c["shadow_pages"] and
              info["pages_written"] == 4*writes + c["shadow_pages"] + switches, "write accounting")
        # Payload only. Every foreground SET writes three pages and one
        # descriptor. Each bank switch adds a descriptor of its own.
        wa = info["pages_written"] / (2 * writes)
        fields = ["copied_records", "mirrored_records", "shadow_pages", "retired_pages",
                  "published_pages", "min_free_pages"]
        if mirrors:
            fields.insert(2, "deferred_records")
        if sparse:
            fields.insert(3, "skipped_slots")
        name = r["case"].removeprefix("copy-cost-").removeprefix("mirror-").removeprefix("sparse-")
        cells = [name] + [f"{c[k]:,}" for k in fields]
        print("| " + " | ".join(cells + [f"{info['pages_written']:,}", f"{wa:.2f}×"]) + " |")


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


def report(rows, order=ORDER):
    check(len(rows) == len(order), "incomplete comparison")
    tail = "" if order == SPARSE else " Copy ms | GET RTT overlap | Poll gap overlap |"
    print("| Run | GET P99 | P99.9 | SET P99 | GET RTT P99 | In window | Ops/s | CPU µs/op | Switches |" + tail)
    print("|---|" + "---:|" * (8 if order == SPARSE else 11))
    for name, row in zip(order, rows):
        kind, mode, mix, size, *variant = name.split("-")
        workloads = {"steady": (4500, 8, 5361), "long": (32000, 12, 57884),
                     "cost": (32000, 4, 19140)}
        offered, seconds, sets = workloads.get(mode, (32000, 2, 9582))
        n, writes = offered * seconds, 4096 + sets
        info, load = row["info"], row["LOAD"]
        plan = dict(keys=4096, value_bytes=8192, clients=16, rate=offered, seconds=seconds)
        if mix == "hot":
            plan.update(hot_keys=128, hot_percent=90)
        check(row["case"] == name and row["plan"] == plan and row["checked"] == 4096, "workload or recovery")
        expected = dict(durability="durable", shards=1, reactor=1, keys=4096, cache_mib=4,
                        read_depth=8, profile_get=0, poll_us=0, overlap_reads=1, async_writes=1,
                        group_sets=1, yield_reads=0, work_budgets=0, rejected_commands=0,
                        reactor_queue_depth=0, async_commits=writes)
        if kind == "mirror":
            expected["defer_mirrors"] = int(variant[0] == "defer")
        if kind == "sparse":
            skip = variant[0] == "skip"
            expected.update(defer_mirrors=1, skip_empty=int(skip))
            count = info["checkpoint_skipped_slots"]
            check(0 <= count < (info["checkpoints"] + 1) * 10240 and
                  (count > 0) == skip, "sparse scan counters")
        if kind in ("copy", "mirror", "sparse"):
            asynchronous = kind in ("mirror", "sparse") or variant[0] == "async"
            expected.update(async_checkpoint=int(asynchronous))
            active = asynchronous and size == "clean"
            check(0 <= info["checkpoint_read_pending"] <= info["checkpoint_read_peak"] <= 8 and
                  (info["checkpoint_reads"] > 0) == (info["checkpoint_read_peak"] > 0) == active,
                  "checkpoint DMA")
            for key in ("checkpoint_reads", "checkpoint_changed_slots", "checkpoint_read_yields"):
                check(info[key] >= 0 and (active or info[key] == 0), "copy counters")
            if mode == "long":
                check(info["checkpoints"] >= 10, "insufficient bank reuse")
        check(all(info[k] == v for k, v in expected.items()), "server or publication")
        check(0 < info["async_gets"] <= n - sets and 0 <= info["reactor_queue_peak"] <= 16 and
              0 < info["async_read_peak"] <= 8, "queue metrics")
        check(info["checkpoints"] >= 0 and (info["checkpoints"] > 0) == (size == "clean") and
              info["commit_generations"] >= writes + info["checkpoints"] and
              info["pages_written"] >= writes*4 + info["checkpoints"], "checkpoint control")
        check(load["completed"] == n and 0 <= load["in_window"] <= n and load["drain_ns"] >= 0
              and (load["in_window"] == n) == (load["drain_ns"] == 0), "completed replies")
        check(row["elapsed_ns"] >= seconds*10**9 + load["drain_ns"] and min(row["ticks"], row["hz"]) > 0,
              "process metrics")
        for op, count in (("GET", n - sets), ("SET", sets)):
            data, sums = row[op], row[op + "_SUM"]
            check(data["samples"] == count and 0 < data["rtt_p99_ns"] <= data["p99_ns"] <= data["p999_ns"]
                  and sums["elapsed_ns"] == sums["dispatch_ns"] + sums["rtt_ns"], "client accounting")
        check(row["DISPATCH"]["blocked_ns"] + row["DISPATCH"]["other_ns"] == row["GET_SUM"]["dispatch_ns"],
              "GET dispatch")
        check(("trace" in row) == (mode == "trace"), "trace mode")
        extra = [] if order == SPARSE else ["—"] * 3
        if mode == "trace":
            t = row["trace"]
            check(t["paired"] == n and t["switches"] == info["checkpoints"] and
                  0 <= t["copy_ns"] <= seconds*10**9 + load["drain_ns"] and
                  0 <= t["gap_copy_ns"] <= min(t["gap_ns"], t["copy_ns"]) and
                  0 <= t["copy_get_ns"] <= row["GET_SUM"]["rtt_ns"] and
                  0 <= t["copy_gets"] <= n - sets, "timing bounds")
            check((t["copy_ns"] > 0) == (t["copy_slices"] > 0) == (size == "clean") and
                  (t["copy_get_ns"] > 0) == (t["copy_gets"] > 0) == (size == "clean"), "copy intervals")
            if t["onset"]:
                check(t["onset"]["rtt"] + t["onset"]["dispatch"] == sum(t["onset_intervals"].values())
                      and 0 <= t["onset_copy_ns"] <= t["onset"]["rtt"], "onset accounting")
            extra = [f"{t['copy_ns']/1e6:,.1f}", f"{t['copy_get_ns']/row['GET_SUM']['rtt_ns']:.1%}",
                     f"{t['gap_copy_ns']/t['gap_ns']:.1%}" if t["gap_ns"] else "—"]
        cpu = row["ticks"] * 1e6 / row["hz"] / (n + 4096)
        rate = n / (seconds + load["drain_ns"]/1e9)
        cells = [name.removeprefix(kind + "-"), f"{row['GET']['p99_ns']/1000:,.1f}",
                 f"{row['GET']['p999_ns']/1000:,.1f}", f"{row['SET']['p99_ns']/1000:,.1f}",
                 f"{row['GET']['rtt_p99_ns']/1000:,.1f}", f"{load['in_window']:,}", f"{rate:,.0f}",
                 f"{cpu:.2f}", str(info["checkpoints"]), *extra]
        print("| " + " | ".join(cells) + " |")
    if order in (COST, MIRRORS, SPARSE):
        print()
        costs(rows, order != COST, order == SPARSE)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("input", type=Path)
    cli.add_argument("--save", type=Path)
    suites = {"pressure": ORDER, "copy": COPY, "load": LOAD, "cost": COST, "mirrors": MIRRORS,
              "sparse": SPARSE, "burst": BURST}
    cli.add_argument("--suite", choices=suites, default="pressure")
    args = cli.parse_args()
    order = suites[args.suite]
    rows = ([read(args.input / name) for name in order] if args.input.is_dir()
            else [json.loads(line) for line in args.input.read_text().splitlines()])
    if order == BURST:
        burst(rows)
    else:
        report(rows, order)
    if args.save:
        args.save.write_text("".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows))
