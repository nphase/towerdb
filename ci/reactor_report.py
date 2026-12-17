# SPDX-License-Identifier: BUSL-1.1
"""Validate the paired single-shard PCIe server trials and print Markdown."""
from argparse import ArgumentParser
from pathlib import Path
import re

from durable_report import check
from profile_report import PROFILE, LATENCY, SUMS, PARTS

MODES = ("worker", "inline", "async", "poll")
LOADS = {1000: (4, 6830, 1170), 4500: (16, 30639, 5361)}
METRICS = PROFILE | {"keys", "rejected_commands", "shards", "checkpoints", "cache_mib",
                     "commit_generations", "reactor", "read_depth", "poll_us",
                     "async_read_full", "async_gets", "async_read_peak", "profile_get",
                     "server_millicpu"}
PAIR = ("async", "worker")
SKEW = ("async", "cache4", "cache64")
PUBLICATION = ("async", "overlap", "cache64", "overlap64")
DATA = ("queued", "data", "queued64", "data64")
OVERLAP = {"overlap", "overlap64", *DATA}
DATA_STATS = {"async_data_pages", "async_data_writes", "reactor_gets_completed_during_data"}
STAGES = ("active", "slot", "drain", "maintenance", "command")
LIMITS = (25, 50, 100, 250)
STALL_STATS = {f"reactor_{stage}_{key}" for stage in STAGES
               for key in ("count", "max_ns", *(f"ge{us}us" for us in LIMITS))}
LATE = {"dispatch_only", "rtt_only", "both", "combined", "dispatch_ns", "rtt_ns"}
COMMIT_STATS = {"overlap_reads", "async_commits", "commit_queue_stops",
                "gets_during_commit", "reactor_gets_completed_during_commit"}
QUEUE_STATS = {"reactor_commands_deferred", "reactor_queue_depth", "reactor_queue_peak"}
CACHE = {"cache4": 4, "cache64": 64, "overlap64": 64, "queued64": 64, "data64": 64}
HOT_GETS = {1000: 6197, 4500: 27630}
CACHE_STATS = {"cache_page_hits", "cache_page_misses"}
GROUPS = {"GET_HOT", "GET_COLD", "GET_HOT_SUM", "GET_COLD_SUM"}


def parse_load(line, total):
    match = re.fullmatch(r"LOAD completed=(\d+) in_window=(\d+) drain_ns=(\d+)", line)
    check(match, "invalid LOAD fields")
    completed, within, drain = map(int, match.groups())
    check(completed == total and within <= total, "inconsistent LOAD totals")
    check((within == total) == (drain == 0), "inconsistent drain time")
    return {"completed": completed, "in_window": within, "drain_ns": drain}


def parse_dispatch(line):
    match = re.fullmatch(r"DISPATCH after_get=(\d+) after_set=(\d+) blocked_ns=(\d+) other_ns=(\d+)", line)
    check(match, "invalid DISPATCH fields")
    return dict(zip(("after_get", "after_set", "blocked_ns", "other_ns"), map(int, match.groups())))


def validate_dispatch(row):
    wait = row["DISPATCH"]
    count = wait["after_get"] + wait["after_set"]
    check(count <= row["GET"]["samples"] and wait["after_set"] <= row["SET"]["samples"] and
          (count == 0) == (wait["blocked_ns"] == 0), "blocked request count")
    check(wait["blocked_ns"] + wait["other_ns"] == row["GET_SUM"]["dispatch_ns"],
          "dispatch totals")


def validate_late(row, gets):
    late = row["GET_LATE"]
    count = sum(late[k] for k in ("dispatch_only", "rtt_only", "both", "combined"))
    elapsed = late["dispatch_ns"] + late["rtt_ns"]
    check(count <= gets and elapsed >= count * 250000 and
          row["GET_SUM"]["elapsed_ns"] - elapsed <= (gets - count) * 249999,
          "inconsistent late GETs")
    for field in ("dispatch", "rtt"):
        ns = late[field + "_ns"]
        check(250000 * (late[field + "_only"] + late["both"]) <= ns <= row["GET_SUM"][field + "_ns"],
              "inconsistent late time")


def validate_timing(row, previous, gets):
    validate_late(row, gets)
    for stage in STAGES:
        prefix = "reactor_" + stage + "_"
        maximum = row[prefix + "max_ns"]
        check(maximum >= previous.get(prefix + "max_ns", 0), "peak time regression")
        last = row[prefix + "count"] - previous.get(prefix + "count", 0)
        check(last >= 0, "negative interval count")
        for us in LIMITS:
            field = f"{prefix}ge{us}us"
            delta = row[field] - previous.get(field, 0)
            check(0 <= delta <= last and bool(row[field]) == (maximum >= us * 1000),
                  "invalid stall threshold")
            last = delta
    check(row["reactor_slot_count"] == row["async_read_full"], "slot count mismatch")


def validate(mode, rate, row, previous, skew, publication, queue, data, timed):
    required = METRICS | {"GET", "SET", "GET_SUM", "SET_SUM"}
    if skew:
        required |= GROUPS | CACHE_STATS
    if publication:
        required |= COMMIT_STATS
    if queue:
        required |= QUEUE_STATS
    if data or timed:
        required |= DATA_STATS
    if timed:
        required |= STALL_STATS | {"GET_LATE", "async_writes"}
    if "LOAD" in row:
        required.add("LOAD")
    if "DISPATCH" in row:
        required.add("DISPATCH")
    check(row.keys() == required, "incomplete trial")
    if "DISPATCH" in row:
        validate_dispatch(row)
    if timed:
        check(row["async_writes"] == data, "async write option")
        validate_timing(row, previous, LOADS[rate][1])
    check(row["profile_get"] == row["shards"] == 1 and row["keys"] == 4096, "fixture")
    check(row["cache_mib"] == CACHE.get(mode, 0) and row["checkpoints"] == row["rejected_commands"] == 0,
          "unexpected cache, checkpoint or rejected operation")
    check(row["reactor"] == (mode != "worker"), "reactor setting")
    check(row["poll_us"] == (1500 if mode == "poll" else 0), "poll setting")
    check(row["server_millicpu"] > 0, "missing CPU usage")
    check(row["commit_generations"] > previous.get("commit_generations", 0), "missing commit")
    _, gets, sets = LOADS[rate]
    samples = {"GET": gets, "SET": sets}
    if skew:
        samples.update(GET_HOT=HOT_GETS[rate], GET_COLD=gets - HOT_GETS[rate])
        for k in SUMS:
            check(row["GET_SUM"][k] == row["GET_HOT_SUM"][k] + row["GET_COLD_SUM"][k],
                  "hot and cold totals")
    for op, count in samples.items():
        check(row[op]["samples"] == count, "client sample count")
        quantiles = [row[op][k] for k in ("p50_ns", "p99_ns", "p999_ns", "p9999_ns", "max_ns")]
        check(0 < quantiles[0] and quantiles == sorted(quantiles), "inconsistent latency")
        sums = row[op + "_SUM"]
        check(sums["rtt_ns"] + sums["dispatch_ns"] == sums["elapsed_ns"], "client totals")
    check(row["get_samples"] - previous.get("get_samples", 0) == gets, "server sample count")

    def delta(k):
        return row[k] - previous.get(k, 0)

    if publication:
        enabled = mode in OVERLAP
        check(row["overlap_reads"] == enabled, "overlap setting")
        commits = delta("async_commits")
        check(commits == (4096 + sets if enabled else 0), "async publication count")
        stops = delta("commit_queue_stops")
        check(0 <= stops <= commits, "commit waits")
        if queue:
            # One request per connection. Serial preload and the INFO snapshot
            # after all clients exit cannot contribute to the backlog.
            count = delta("reactor_commands_deferred")
            peak = row["reactor_queue_peak"]
            check(row["reactor_queue_depth"] == 0, "queue did not drain")
            check(stops <= count <= (gets + sets if enabled else 0), "deferred commands")
            check(previous.get("reactor_queue_peak", 0) <= peak <= LOADS[rate][0],
                  "invalid queue peak")
            check(peak <= row["reactor_commands_deferred"] and
                  bool(peak) == bool(row["reactor_commands_deferred"]), "missing queue activity")
        check(0 <= delta("reactor_gets_completed_during_commit") <=
              delta("gets_during_commit") <= (gets if enabled else 0), "overlap counts")

        if timed and not data:
            check(all(row[field] == 0 for field in DATA_STATS), "unexpected async data")
        if data:
            # One SET per commit. Each record occupies exactly three pages.
            check(delta("async_data_writes") == commits and delta("async_data_pages") == 3 * commits,
                  "data write counts")
            check(0 <= delta("reactor_gets_completed_during_data") <=
                  delta("reactor_gets_completed_during_commit"), "GETs during data writes")

    concurrent = mode in ("async", "poll") or mode in OVERLAP or mode in CACHE
    check(row["read_depth"] == (8 if concurrent else 1), "read depth")
    if concurrent:
        issued = delta("async_gets")
        check(0 <= issued <= gets, "unexpected asynchronous GET count")
        check(0 <= row["async_read_peak"] <= min(8, row["async_gets"]), "queue depth")
        check(bool(row["async_gets"]) == bool(row["async_read_peak"]), "missing peak")
        if mode in CACHE:
            # SET probes also contribute to these page counters. Each GET
            # here touches three pages and every request names an existing key.
            check(delta("cache_page_hits") >= 3 * (gets - issued), "missing cache hits")
            check(delta("cache_page_misses") >= 3 * issued, "missing cache misses")
        else:
            check(issued == gets, "unexpected synchronous GET")
            if skew:
                check(all(row[k] == 0 for k in CACHE_STATS), "cache disabled")
    else:
        check(row["async_read_peak"] == row["async_gets"] == row["async_read_full"] == 0,
              "unexpected async activity")
    check(row["async_read_peak"] >= previous.get("async_read_peak", 0), "peak regression")
    check(row["async_read_full"] >= previous.get("async_read_full", 0), "slot counter regression")
    # The second INFO snapshot contains both runs. Only additive counters
    # can be differenced. Keep the histograms as raw cumulative observations.
    check(0 <= delta("get_storage_over_budget") <= delta("get_slow_count") <= gets, "slow counts")
    for suffix in ("sum_ns", "slow_sum_ns"):
        check(delta("get_total_" + suffix) == sum(delta(f"get_{s}_{suffix}") for s in PARTS),
              "stage totals")
        for s in PARTS:
            check(delta(f"get_{s}_{suffix}") >= 0, "counter regression")
    check(delta("get_total_sum_ns") <= row["GET_SUM"]["rtt_ns"], "span exceeds RTT")


def parse(text, modes=MODES, initial_generation=1):
    check(initial_generation > 0, "invalid initial generation")
    expected = [(mode, n, rate) for n, order in ((1, modes), (2, reversed(modes)))
                for mode in order for rate in LOADS]
    publication = modes in (PUBLICATION, DATA)
    skew = modes == SKEW or publication
    metrics = METRICS | CACHE_STATS if skew else METRICS
    if publication:
        metrics = metrics | COMMIT_STATS | QUEUE_STATS | DATA_STATS | STALL_STATS | {"async_writes"}
    workload = r"keys=4096 value_bytes=8192 clients=(\d+) rate=(\d+) seconds=8"
    if skew:
        workload += " hot_keys=128 hot_percent=90"
    rows, clean = {}, []
    active = row = None
    seen = set()
    for line in text.splitlines():
        if line.startswith("CASE "):
            _, mode, n = line.split()
            active = (mode, int(n))
            check(active not in seen and len(rows) < len(expected)
                  and active == expected[len(rows)][:2] and line == f"CASE {mode} {int(n)}",
                  "unexpected case")
            seen.add(active)
            row = None
        elif active and line.startswith("keys="):
            match = re.fullmatch(workload, line)
            check(match, "workload")
            clients, rate = map(int, match.groups())
            check(rate in LOADS and clients == LOADS[rate][0], "load")
            key = (*active, rate)
            check(key not in rows, "duplicate case")
            row = rows[key] = {}
        elif row is None:
            continue
        elif line.startswith("DISPATCH"):
            check("DISPATCH" not in row, "duplicate DISPATCH")
            row["DISPATCH"] = parse_dispatch(line)
        elif line.startswith("LOAD"):
            check("LOAD" not in row, "duplicate LOAD")
            row["LOAD"] = parse_load(line, rate * 8)
        elif publication and line.startswith("GET_LATE "):
            check("GET_LATE" not in row and re.fullmatch(r"GET_LATE( [a-z_]+=[0-9]+)+", line),
                  "invalid paired timings")
            values = dict(item.split("=") for item in line.split()[1:])
            check(values.keys() == LATE and len(line.split()) == 1 + len(LATE), "late fields")
            row["GET_LATE"] = {k: int(v) for k, v in values.items()}
        elif re.fullmatch(r"(GET|SET|GET_HOT|GET_COLD)(_SUM)?( [a-z0-9_]+=[0-9]+)+", line):
            op, *items = line.split()
            values = {k: int(v) for k, v in (x.split("=") for x in items)}
            check(op not in row and len(items) == len(values), "duplicate field")
            check(values.keys() == (SUMS if op.endswith("_SUM") else LATENCY), "client fields")
            row[op] = values
        elif re.fullmatch(r"[a-z0-9_]+:[0-9]+", line):
            k, val = line.split(":")
            if k not in metrics:
                continue
            check(k not in row, "duplicate metric")
            row[k] = int(val)
        else:
            continue
        clean.append(line)
    check(list(rows) == expected, "missing or out-of-order measurements")
    check(sum("LOAD" in r for r in rows.values()) in (0, len(rows)), "partial LOAD data")
    check(sum("DISPATCH" in r for r in rows.values()) in (0, len(rows)), "partial DISPATCH data")
    last = initial_generation
    # Historical publication logs predate the queue. Require all three
    # counters on every snapshot once any of them appears.
    queue = modes == DATA or any(QUEUE_STATS.intersection(row) for row in rows.values())
    timed = any("GET_LATE" in row or "async_writes" in row for row in rows.values())
    data_stats = not timed and any(DATA_STATS.intersection(row) for row in rows.values())
    for (mode, n, rate), row in rows.items():
        previous = rows[mode, n, 1000] if rate == 4500 else {}
        data = mode in ("data", "data64") if modes == DATA else data_stats
        validate(mode, rate, row, previous, skew, publication, queue, data, timed)
        check(row["commit_generations"] > last, "fixture reset")
        if skew:
            # One generation per durable SET after the starting snapshot.
            check(row["commit_generations"] - last == 4096 + LOADS[rate][2],
                  "unexpected durable commit count")
        last = row["commit_generations"]
    return rows, clean


def report(rows, modes=MODES):
    for rate in LOADS:
        print(f"### {rate:,} scheduled requests per second\n")
        print("| Mode | GET P99 (µs) | GET RTT P99 (µs) | Dispatch P99 (µs, GET) | "
              "SET P99 (µs) | Server vCPU |")
        print("|---|---:|---:|---:|---:|---:|")
        for mode in modes:
            pair = [rows[mode, n, rate] for n in (1, 2)]
            cells = [" / ".join(f"{r[op][key] / 1000:,.1f}" for r in pair) for op, key in
                     (("GET", "p99_ns"), ("GET", "rtt_p99_ns"), ("GET", "dispatch_p99_ns"),
                      ("SET", "p99_ns"))]
            cells.append(" / ".join(f'{r["server_millicpu"] / 1000:.2f}' for r in pair))
            print(f"| {mode} | " + " | ".join(cells) + " |")
        print()


def report_skew(rows):
    for rate, (_, gets, _) in LOADS.items():
        print(f"### {rate:,} scheduled requests per second\n")
        print("| Cache | GET P99 (µs) | Hot GET P99 (µs) | Cold GET P99 (µs) | "
              "SET P99 (µs) | GETs sent to NVMe |")
        print("|---|---:|---:|---:|---:|---:|")
        for mode in SKEW:
            pair = [rows[mode, n, rate] for n in (1, 2)]
            cells = [" / ".join(f'{r[op]["p99_ns"] / 1000:,.1f}' for r in pair)
                     for op in ("GET", "GET_HOT", "GET_COLD", "SET")]
            issued = [r["async_gets"] - (rows[mode, n, 1000]["async_gets"] if rate == 4500 else 0)
                      for n, r in enumerate(pair, 1)]
            cells.append(" / ".join(f"{n / gets:.2%}" for n in issued))
            name = f"{CACHE[mode]} MiB" if mode in CACHE else "Off"
            print(f"| {name} | " + " | ".join(cells) + " |")
        print()


def report_publication(rows):
    for rate in LOADS:
        print(f"### {rate:,} scheduled requests per second\n")
        print("| Cache | Overlap | GET P99 (µs) | Hot GET P99 (µs) | Cold GET P99 (µs) | "
              "SET P99 (µs) | GETs started during commits | GETs completed during commits |")
        print("|---|---|---:|---:|---:|---:|---:|---:|")
        for mode in PUBLICATION:
            pair = [rows[mode, n, rate] for n in (1, 2)]
            cells = [" / ".join(f'{r[op]["p99_ns"] / 1000:,.1f}' for r in pair)
                     for op in ("GET", "GET_HOT", "GET_COLD", "SET")]
            for k in ("gets_during_commit", "reactor_gets_completed_during_commit"):
                counts = [r[k] - (rows[mode, n, 1000][k] if rate == 4500 else 0)
                          for n, r in enumerate(pair, 1)]
                cells.append(" / ".join(f"{n:,}" for n in counts))
            cache = f"{CACHE[mode]} MiB" if mode in CACHE else "Off"
            enabled = "On" if mode in OVERLAP else "Off"
            print(f"| {cache} | {enabled} | " + " | ".join(cells) + " |")
        print()


def report_queue(rows):
    print("| Requests/s | Cache | Deferred commands | Publications with new waiters | "
          "Peak queue since startup |")
    print("|---:|---|---:|---:|---:|")
    for rate in LOADS:
        for mode in ("overlap", "overlap64"):
            cells = []
            for field in ("reactor_commands_deferred", "commit_queue_stops", "reactor_queue_peak"):
                pair = []
                for n in (1, 2):
                    value = rows[mode, n, rate][field]
                    if rate == 4500 and field != "reactor_queue_peak":
                        value -= rows[mode, n, 1000][field]
                    pair.append(f"{value:,}")
                cells.append(" / ".join(pair))
            cache = f"{CACHE[mode]} MiB" if mode in CACHE else "Off"
            print(f"| {rate:,} | {cache} | " + " | ".join(cells) + " |")
    print()


def report_data(rows):
    print("| Requests/s | Cache | Data writes | GET P99 (µs) | GET dispatch P99 (µs) | "
          "GET RTT P99 (µs) | SET P99 (µs) | GET replies during data writes |")
    print("|---:|---|---|---:|---:|---:|---:|---:|")
    for rate in LOADS:
        for mode in DATA:
            pair = [rows[mode, n, rate] for n in (1, 2)]
            cells = [" / ".join(f"{r[op][key] / 1000:,.1f}" for r in pair) for op, key in
                     (("GET", "p99_ns"), ("GET", "dispatch_p99_ns"), ("GET", "rtt_p99_ns"),
                      ("SET", "p99_ns"))]
            field = "reactor_gets_completed_during_data"
            if mode in ("data", "data64"):
                counts = [r[field] - (rows[mode, n, 1000][field] if rate == 4500 else 0)
                          for n, r in enumerate(pair, 1)]
                cells.append(" / ".join(f"{count:,}" for count in counts))
            else:
                cells.append("—")
            cache = f"{CACHE[mode]} MiB" if mode in CACHE else "Off"
            driver = "Async" if mode in ("data", "data64") else "Sync"
            print(f"| {rate:,} | {cache} | {driver} | " + " | ".join(cells) + " |")
    print()


def report_stalls(rows):
    print("| Cache | Data writes | Late GETs | Dispatch only | RTT only | Both | Combined | "
          "Active passes ≥250 µs |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    for mode in DATA:
        cells = []
        for n in (1, 2):
            row = rows[mode, n, 4500]
            late = row["GET_LATE"]
            parts = [late[k] for k in ("dispatch_only", "rtt_only", "both", "combined")]
            key = "reactor_active_ge250us"
            cells.append([sum(parts), *parts, row[key] - rows[mode, n, 1000][key]])
        cache = "64 MiB" if mode in CACHE else "Off"
        driver = "Async" if mode in ("data", "data64") else "Sync"
        print(f"| {cache} | {driver} | " + " | ".join(f"{a:,} / {b:,}" for a, b in zip(*cells)) + " |")
    print()


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--save", type=Path, help="export validated measurements only")
    parser.add_argument("--initial-generation", type=int, default=1,
                        help="generation before the first preload (default 1)")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--data", action="store_true", help="compare queued and async data writes")
    group.add_argument("--publication", action="store_true", help="check durable overlap")
    group.add_argument("--skew", action="store_true", help="check the cache comparison")
    group.add_argument("--pair", action="store_true", help="check the async/worker repeat")
    args = parser.parse_args()
    modes = PUBLICATION if args.publication else SKEW if args.skew else PAIR if args.pair else MODES
    if args.data:
        modes = DATA
    runs, records = parse(args.log.read_text(), modes, args.initial_generation)
    if args.data:
        report_data(runs)
        if "GET_LATE" in runs["data", 1, 1000]:
            report_stalls(runs)
    elif args.publication:
        report_publication(runs)
        if "reactor_queue_peak" in runs["async", 1, 1000]:
            report_queue(runs)
    elif args.skew:
        report_skew(runs)
    else:
        report(runs, modes)
    if args.save:
        with args.save.open("x") as output:
            output.write("\n".join(records) + "\n")
