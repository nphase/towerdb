# SPDX-License-Identifier: BUSL-1.1
"""Reconcile initial loads with publication generations and per-drive byte counts."""
import json
from pathlib import Path
import re
import sys

from durable_report import check
from route_capacity import LIMIT

ORDER = ("SET NX", "MSETNX", "MSETNX", "SET NX")
COUNT, STEP, WORKERS = 16384, 4096, 8


def load_bounds(keys, owners, workers, step):
    """Bounds for one uninterrupted initial load with full values and no cleaning."""
    check(1 <= keys <= LIMIT and 1 <= owners <= 64 and 1 <= workers <= 64 and
          1 <= step <= (1 << 20), "invalid load geometry")
    buckets = owners * workers * ((keys + step - 1) // step)
    # Every active worker can leave one short group per owner at each checkpoint.
    low = (keys + 6) // 7
    high = min(keys, (keys + 6 * buckets) // 7)

    def written(commands):
        return 4096 * (owners + 3 * keys + commands)

    return low, high, written(low), written(high), written(keys)


def churn_traffic(load, recovery, initial, final):
    """One four-controller load and timed run, with no intervening target restart."""
    counts = load["routing"]["observed_keys"]
    groups = load["msetnx_by_owner"]
    recovered = recovery["owner_counts"]
    sets = recovered["sets"]
    check(all(len(row) == 4 and all(type(n) is int and n >= 0 for n in row)
              for row in (initial, final, counts, groups, sets)), "invalid owner counters")
    check(counts == recovered["keys"] and sum(counts) == load["written"] == recovery["checked"]
          and sum(sets) * 20 == recovery["commands"] * 3
          and all(g <= n <= 7 * g for g, n in zip(groups, counts)), "inconsistent workload")
    # Each fresh namespace starts with one descriptor. Only MSETNX
    # publications follow until the first timed SET on these images.
    expected = [4096 * (1 + 3*n + g) for n, g in zip(counts, groups)]
    check(initial == expected, "unexpected controller writes during load")
    timed = [b-a for a, b in zip(initial, final)]
    data = [3 * n * 4096 for n in sets]
    check(all(n >= floor and n % 4096 == 0 for n, floor in zip(timed, data)),
          "missing controller writes for foreground SETs")
    return dict(load_bytes=initial, after_load_bytes=timed, set_data_bytes=data)


def validate_loads(rows, order, count, step, workers, pages):
    check([r["mode"] for r in rows] == list(order), "incomplete insert comparison")
    check(len({r["images"] for r in rows}) == len(rows) and
          all(re.fullmatch("[0-9a-f]{64}", r["images"]) for r in rows), "invalid or repeated fixture")
    for field in ("population", "binary"):
        check(len({r[field] for r in rows}) == 1 and re.fullmatch("[0-9a-f]{64}", rows[0][field]),
              "population or binary changed")
    for row in rows:
        counts = row["load"]["snapshot"]["keys"]
        check(counts == rows[0]["load"]["snapshot"]["keys"] and len(counts) == 4 and
              sum(counts) == count and 0 < min(counts) <= max(counts) <= (pages - 8)//4, "owner totals")
        check(row["pages"] == pages, "different device geometry")
        load = row["load"]["client"]
        check(load["checkpoint_keys"] == step and load["checkpointed_before"] == load["reused"] == 0
              and load["written"] == count, "expected fresh load")
        if row["mode"] == "MSETNX":
            groups = load.get("msetnx_by_owner", [])
            check(len(groups) == 4 and all(0 < g <= n <= g * 7 for g, n in zip(groups, counts)),
                  "invalid insert groups")
        else:
            check("msetnx_by_owner" not in load, "unexpected conditional batches")
            groups = counts
        low, high, smaller, larger, singles = load_bounds(count, 4, workers, step)
        expected = [4096 * (1 + 3*n + g) for n, g in zip(counts, groups)]
        if row["mode"] == "MSETNX":
            check(low <= sum(groups) <= high and smaller <= sum(expected) <= larger, "group bounds")
        else:
            check(sum(expected) == singles, "single insert bounds")
        for label in ("load", "verify"):
            stage = row[label]
            client = stage["client"]
            check(stage["native_mtls"] == 1 and stage["initial"] == (0 if label == "load" else count)
                  and client["action"] == ("resume" if label == "load" else "verify")
                  and client["count"] == count and client["first"] == LIMIT - count
                  and client["payload_bytes"] == count * 8192 and client["workers"] == workers
                  and client["elapsed_ns"] > 0, "client totals")
            written = expected if label == "load" else [0]*4
            check(stage["controller_bytes"] == written and
                  stage["snapshot"] == dict(keys=counts, refusals=0, checkpoints=0,
                                            generations=4 + sum(groups), pages_written=sum(written)//4096),
                  "publication or media mismatch")


def validate(rows):
    validate_loads(rows, ORDER, COUNT, STEP, WORKERS, 32768)


def report(rows):
    validate(rows)
    print("| Insert | Load s | Keys/s | Commits | Controller bytes | Verify s |")
    print("|---|---:|---:|---:|---:|---:|")
    for row in rows:
        stage = row["load"]
        seconds = stage["client"]["elapsed_ns"] / 1e9
        print(f'| {row["mode"]} | {seconds:.3f} | {COUNT/seconds:,.0f} | '
              f'{stage["snapshot"]["generations"]-4:,} | {sum(stage["controller_bytes"]):,} | '
              f'{row["verify"]["client"]["elapsed_ns"]/1e9:.3f} |')


def sizing():
    low, high, smaller, larger, singles = load_bounds(LIMIT, 4, 8, 65536)
    print("| Method | Publications | Data and descriptor bytes written |")
    print("|---|---:|---:|")
    print(f"| SET NX | {LIMIT:,} | {singles:,} |")
    print(f"| MSETNX lower bound | {low:,} | {smaller:,} |")
    print(f"| MSETNX upper bound | {high:,} | {larger:,} |")


if __name__ == "__main__":
    path = (Path(sys.argv[1]) if len(sys.argv) > 1 else
            Path(__file__).resolve().parents[1] / "docs/results/docker-conditional-inserts.jsonl")
    report([json.loads(line) for line in path.read_text().splitlines()])
    print()
    sizing()
