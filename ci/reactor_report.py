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


def validate(mode, rate, row, previous):
    check(row.keys() == METRICS | {"GET", "SET", "GET_SUM", "SET_SUM"}, "incomplete trial")
    check(row["profile_get"] == row["shards"] == 1 and row["keys"] == 4096, "fixture")
    check(row["cache_mib"] == row["checkpoints"] == row["rejected_commands"] == 0,
          "unexpected cache, checkpoint or rejected operation")
    check(row["reactor"] == (mode != "worker"), "reactor setting")
    check(row["poll_us"] == (1500 if mode == "poll" else 0), "poll setting")
    check(row["server_millicpu"] > 0, "missing CPU usage")
    check(row["commit_generations"] > previous.get("commit_generations", 0), "missing commit")
    _, gets, sets = LOADS[rate]
    for op, count in (("GET", gets), ("SET", sets)):
        check(row[op]["samples"] == count, "client sample count")
        sums = row[op + "_SUM"]
        check(sums["rtt_ns"] + sums["dispatch_ns"] == sums["elapsed_ns"], "client totals")
    check(row["get_samples"] - previous.get("get_samples", 0) == gets, "server sample count")
    concurrent = mode in ("async", "poll")
    check(row["read_depth"] == (8 if concurrent else 1), "read depth")
    if concurrent:
        check(1 <= row["async_read_peak"] <= 8, "queue depth")
        check(row["async_gets"] == row["get_samples"], "unexpected synchronous GET")
    else:
        check(row["async_read_peak"] == row["async_gets"] == row["async_read_full"] == 0,
              "unexpected async activity")
    check(row["async_read_peak"] >= previous.get("async_read_peak", 0), "peak regression")
    check(row["async_read_full"] >= previous.get("async_read_full", 0), "slot counter regression")
    # The second INFO snapshot contains both runs. Only additive counters
    # can be differenced. Keep the histograms as raw cumulative observations.
    def delta(k):
        return row[k] - previous.get(k, 0)
    check(0 <= delta("get_storage_over_budget") <= delta("get_slow_count") <= gets, "slow counts")
    for suffix in ("sum_ns", "slow_sum_ns"):
        check(delta("get_total_" + suffix) == sum(delta(f"get_{s}_{suffix}") for s in PARTS),
              "stage totals")
        for s in PARTS:
            check(delta(f"get_{s}_{suffix}") >= 0, "counter regression")
    check(delta("get_total_sum_ns") <= row["GET_SUM"]["rtt_ns"], "span exceeds RTT")


def parse(text, modes=MODES):
    expected = [(mode, n, rate) for n, order in ((1, modes), (2, reversed(modes)))
                for mode in order for rate in LOADS]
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
            match = re.fullmatch(r"keys=4096 value_bytes=8192 clients=(\d+) rate=(\d+) seconds=8", line)
            check(match, "workload")
            clients, rate = map(int, match.groups())
            check(rate in LOADS and clients == LOADS[rate][0], "load")
            key = (*active, rate)
            check(key not in rows, "duplicate case")
            row = rows[key] = {}
        elif row is None:
            continue
        elif re.fullmatch(r"(GET|SET)(_SUM)?( [a-z0-9_]+=[0-9]+)+", line):
            op, *items = line.split()
            values = {k: int(v) for k, v in (x.split("=") for x in items)}
            check(op not in row and len(items) == len(values), "duplicate field")
            check(values.keys() == (SUMS if op.endswith("_SUM") else LATENCY), "client fields")
            row[op] = values
        elif re.fullmatch(r"[a-z0-9_]+:[0-9]+", line):
            k, val = line.split(":")
            if k not in METRICS:
                continue
            check(k not in row, "duplicate metric")
            row[k] = int(val)
        else:
            continue
        clean.append(line)
    check(list(rows) == expected, "missing or out-of-order measurements")
    last = 0
    for (mode, n, rate), row in rows.items():
        validate(mode, rate, row, rows[mode, n, 1000] if rate == 4500 else {})
        check(row["commit_generations"] > last, "fixture reset")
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


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--save", type=Path, help="export validated measurements only")
    parser.add_argument("--pair", action="store_true", help="check the async/worker repeat")
    args = parser.parse_args()
    modes = PAIR if args.pair else MODES
    runs, records = parse(args.log.read_text(), modes)
    report(runs, modes)
    if args.save:
        with args.save.open("x") as output:
            output.write("\n".join(records) + "\n")
