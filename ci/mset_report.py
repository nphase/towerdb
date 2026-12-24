# SPDX-License-Identifier: BUSL-1.1
"""Match per-owner conditional load forecasts against SPDK, INFO and restart verification."""
import argparse
import json
from pathlib import Path

from durable_report import check
from insert_report import load_bounds, validate_loads
from route_capacity import LIMIT, MASK, parse, plan, slice_pages
from stream_check import fields, verify

COUNT, STEP, WORKERS = 65560, 65536, 8
ORDER = ((1, False), (1, True), (4, True), (4, False))
RESULTS = Path(__file__).resolve().parents[1] / "docs/results"


def tally(row, owners, count, routes=None):
    chunks = (count + STEP - 1) // STEP
    expected = dict(first=LIMIT-count, count=count, owners=owners, workers=WORKERS, checkpoint_keys=STEP)
    check(all(type(row[k]) is int for k in (*expected, "threads", "id_sum", "hash_sum")) and
          all(row[k] == n for k, n in expected.items()) and 1 <= row["threads"] <= min(128, chunks)
          and row["id_sum"] == (count * (2*LIMIT - count - 1) // 2) & MASK and
          0 <= row["hash_sum"] <= MASK, "invalid insert scan")
    groups = row["groups"]
    check(len(groups) == owners and all(len(g) == 7 and sum(g[:-1]) <= WORKERS * chunks and
          all(type(n) is int and n >= 0 for n in g) for g in groups), "invalid group histogram")
    keys = [sum(i*n for i, n in enumerate(g, 1)) for g in groups]
    commits = [sum(g) for g in groups]
    # One to four extents per command. A fresh load never reaches wrap.
    commands = [sum(g) + sum(g[4:]) for g in groups]
    low, high, *_ = load_bounds(count, owners, WORKERS, STEP)
    check(sum(keys) == count and low <= sum(commits) <= high, "population mismatch")
    if routes is not None:
        check(all(row[k] == routes[k] for k in ("first", "count", "id_sum", "hash_sum"))
              and keys == plan(routes["bins"], owners)["counts"], "partition mismatch")
    return keys, commits, commands


def validate(rows, live):
    keys, commits, commands = tally(live, 4, COUNT)
    order = ORDER + ORDER[::-1]
    validate_loads(rows, ["MSETNX"] * len(order), COUNT, STEP, WORKERS, slice_pages(max(keys), 75))
    for row, (pollers, combine) in zip(rows, order):
        load = row["load"]
        check(load["snapshot"]["keys"] == keys and load["client"]["msetnx_by_owner"] == commits,
              "loader grouping mismatch")
        for stage in (load, row["verify"]):
            writing = stage is load
            data = (commands if combine else keys) if writing else [0]*4
            writes = [1 + d + c for d, c in zip(data, commits)] if writing else [0]*4
            check(stage["combine"] is (writing and combine) and stage["open_ns"] > 0 and
                  stage["target_cpus"] == [1, 3, 5, 7][:pollers], "unexpected setup")
            check(stage["mset_extents"] == (keys if writing else [0]*4) and
                  stage["mset_commands"] == data and
                  stage["mset_commits"] == (commits if writing else [0]*4) and
                  stage["controller_writes"] == writes, "unexpected write commands")


def validate_cuts(cuts):
    cases = [(op, cut, engine) for op in ("MSETNX", "MSET") for cut in (1, 2, 3, 0)
             for engine in ("native", "seastar")]
    check(len(cuts) == len(cases), "missing process cuts")
    for i, (row, (op, cut, engine)) in enumerate(zip(cuts, cases)):
        other = "native" if engine == "seastar" else "seastar"
        check(row == dict(op=op, cut=cut, engine=engine, reopened=other, acknowledged=not cut,
                          published=cut in (0, 3), writes=cut or 3, pages={1: 12, 2: 21}.get(cut, 22),
                          checked=min(8, i + 1)*7), "unexpected recovery")


def read(name, base=RESULTS):
    return [json.loads(line) for line in (base/name).read_text().splitlines()]


def queue_report(stream, result):
    verified = verify(stream, deadlines=True)
    recovered = json.loads(result.read_text())["recovered"]
    check(verified.pop("checked") == 0 and recovered["checked"] == recovered["live"]["count"] and
          all(recovered[k] == v for k, v in verified.items()), "different stream and recovery")
    rows, windows = {}, []
    for line in stream.read_text().splitlines():
        label, *parts = line.split()
        if label == "WINDOW":
            windows.append(fields(parts))
        elif label in ("DISPATCH", "GET", "GET_SUM", "GET_LATE"):
            rows[label] = fields(parts)
    check(len(windows) > 1, "need at least two seconds")
    pair = max(zip(windows, windows[1:]), key=lambda p: p[0]["blocked_ns"] + p[1]["blocked_ns"])
    blocked = rows["DISPATCH"]["blocked_ns"]
    dispatch = rows["GET_SUM"]["dispatch_ns"]
    check(blocked + rows["DISPATCH"]["other_ns"] == dispatch, "dispatch total")
    print("| Second | GET p99 ms | Before dispatch p99 ms | Round trip p99 ms | Backlog at end |")
    print("|---:|---:|---:|---:|---:|")
    for w in pair:
        print(f'| {w["second"]} | {w["p99_ns"]/1e6:.2f} | {w["dispatch_p99_ns"]/1e6:.2f} | '
              f'{w["rtt_p99_ns"]/1e6:.2f} | {w["backlog"]:,} |')
    share = sum(w["blocked_ns"] for w in pair) / blocked if blocked else 0
    waiting = blocked / dispatch if dispatch else 0
    late = rows["GET_LATE"]
    print(f'\nThese two seconds account for {share:.1%} of total GET wait for earlier replies on '
          f'the same connection. That wait accounts for {waiting:.2%} of cumulative GET dispatch '
          f'delay. Measured round trips alone reached the deadline for {late["both"]+late["rtt_only"]:,} GETs.')


def report(directory=None):
    live = json.loads((RESULTS/"insert-counts-live.json").read_text())
    base = directory or RESULTS
    prefix = "" if directory else "docker-mset-"
    rows = read(prefix + "runs.jsonl", base)
    validate(rows, live)
    validate_cuts(read(prefix + "cuts.jsonl", base))
    routes = parse((RESULTS/"routes-100b.json").read_text())
    print("| Owners | Publications | Data writes | All writes | Controller bytes |")
    print("|---:|---:|---:|---:|---:|")
    for n in (4, 64):
        scan = json.loads((RESULTS/f"insert-counts-{n}.json").read_text())
        keys, commits, commands = tally(scan, n, LIMIT, routes)
        descriptors = sum(commits) + n
        print(f"| {n} | {sum(commits):,} | {sum(commands):,} | {descriptors + sum(commands):,} | "
              f"{4096 * (descriptors + 3*sum(keys)):,} |")
    print()
    print("| Target CPUs | Coalesce | Data writes | All writes | Load s | Keys/s | Verify s |")
    print("|---:|:---|---:|---:|---:|---:|---:|")
    for row in rows:
        load = row["load"]
        elapsed = load["client"]["elapsed_ns"] / 1e9
        print(f'| {len(load["target_cpus"])} | {"on" if load["combine"] else "off"} | '
              f'{sum(load["mset_commands"]):,} | {sum(load["controller_writes"]):,} | '
              f'{elapsed:.3f} | {COUNT/elapsed:,.0f} | {row["verify"]["client"]["elapsed_ns"]/1e9:.3f} |')
    print()
    if directory:
        queue_report(base/"mixed/stream.txt", base/"mixed/verified.json")
    else:
        queue_report(base/"docker-mset-churn.txt", base/"docker-mset-churn.json")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", nargs="?", type=Path, help="use a fresh reproduction directory")
    report(cli.parse_args().directory)
