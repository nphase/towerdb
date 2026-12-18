# SPDX-License-Identifier: BUSL-1.1
"""Match array stalls to client, owner and RAM target activity in one Linux guest."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from cycle_ledger import layout, stream
from cycle_report import matched_mget_order
from durable_report import check
from mget_report import inspect, PERIOD, SAMPLES, watch_duration
from owner_watch import LIMIT, merged, validate as validate_owners
from stall_report import client_records
from target_watch import overlap_test, validate as validate_target

SLOT = 1_000_000_000 // 16000
LANES = 20
WATCH = ("call_cpu", "target_watch", "owner_watch", "exchanges", "requests_sha256")


def requests(path, row):
    raw = (path/"requests").read_bytes()
    records, stats = client_records((path/"client").read_text() + raw.decode(), capacity=True)
    check(all(row[k] == v for k, v in stats.items()), "trace counters")
    # Ignore time already queued on a socket when deciding which exchange
    # stalled. The raw GET percentiles still include every nanosecond.
    events = []
    late = [0]*12
    for j, (r, (_, write)) in enumerate(zip(records, stream(7820, len(records)))):
        refused = f"s{j}" in row["REFUSED_SLOTS"]
        check(r.op == ("REFUSED" if refused else "SET" if write else "GET"), "operation order")
        if not write and r.finish-r.scheduled >= 250_000:
            late[j//16000] += 1
        ready = max(r.scheduled, records[j-LANES].finish if r.seq else 0)
        if r.finish-ready >= LIMIT:
            events.append([j, ready, r.sent, r.finish])
    check(late == [w["late"] for w in row["windows"]], "late GET accounting")
    return dict(exchanges=events, requests_sha256=hashlib.sha256(raw).hexdigest())


def collect(root, name):
    path = root/name
    row = json.loads((path/"verified").read_text())
    check(row["case"] == name, "wrong case")
    if "arraywatch-" in name:
        row.update(requests(path, row))
    return row


def verify(row, logs=None):
    observed = "arraywatch-" in row["case"]
    check(row["case"] in matched_mget_order() and row["arrays"]["socket_owner"] in range(4)
          and all((k in row) == observed for k in WATCH), "wrong array fixture")
    summary = inspect(row, logs)
    if not observed:
        return summary
    duration = watch_duration(row["arrays"], row["LOAD"]["drain_ns"])
    validate_owners(row["owner_watch"], 4, duration)
    validate_target(row["target_watch"], duration)
    check(len(row["call_cpu"]) == SAMPLES and min(row["call_cpu"]) > 0
          and sum(row["call_cpu"]) <= row["arrays"]["cpu_ns"]
          and re.fullmatch(r"[a-f0-9]{64}", row["requests_sha256"]), "client samples")
    previous, finish = -1, [0]*LANES
    schedule = stream(7820, 192000)
    for j, ready, sent, end in row["exchanges"]:
        check(previous < j < len(schedule) and
              max(finish[j%LANES], j*SLOT) <= ready <= sent <= end <= 12*10**9 + row["LOAD"]["drain_ns"]
              and end-ready >= LIMIT and (j >= LANES or ready == j*SLOT), "client event")
        op = "REFUSED" if f"s{j}" in row["REFUSED_SLOTS"] else "SET" if schedule[j][1] else "GET"
        check(end-j*SLOT <= row[op]["max_ns"], "client event maximum")
        previous, finish[j%LANES] = j, end
    if logs:
        check(collect(logs, row["case"]) == row, "changed watch data")
    return summary


def longest(spans, start, end):
    return max((max(0, min(b, end)-max(a, start)) for a, b in spans), default=0)


def overlaps(row, owner, start, end):
    def phases(n):
        return longest(((a, b) for _, a, b, _ in row["owner_watch"][n]["phases"]), start, end)
    return (phases(owner),
            longest(((a, b) for _, a, b, *_ in row["owner_watch"][owner]["io"]), start, end),
            longest(((a, b) for a, b, _ in row["target_watch"]["gaps"]), start, end))


def counts(row):
    # For overlaps, require five continuous milliseconds after dispatch.
    # A slow exchange may overlap more than one source of delay.
    def test(events):
        return overlap_test([(a, b) for _, a, b, *_ in events], LIMIT)

    phases = [test(o["phases"]) for o in row["owner_watch"]]
    io = [overlap_test(merged((a, b) for _, a, b, *_ in o["io"]), LIMIT)
          for o in row["owner_watch"]]
    target = overlap_test([(a, b) for a, b, _ in row["target_watch"]["gaps"]], LIMIT)
    before = initial = calls = phases_hit = io_hit = target_hit = any_hit = 0
    schedule, owners = stream(7820, 192000), layout(7820)
    for j, ready, sent, end in row["exchanges"]:
        if sent-ready >= LIMIT:
            before += 1
            initial += j < LANES
        if end-sent >= LIMIT:
            calls += 1
            owner = owners[schedule[j][0]]
            p, i, t = phases[owner](sent, end), io[owner](sent, end), target(sent, end)
            phases_hit += p
            io_hit += i
            target_hit += t
            any_hit += p or i or t
    return [len(row["exchanges"]), before, initial, calls, phases_hit, io_hit, target_hit, calls-any_hit]


def report(rows, logs=None):
    check([r["case"] for r in rows] == matched_mget_order(), "matched case order")
    for k in ("towerd", "latency", "client", "arrays"):
        check(len({r["sha256"][k] for r in rows}) == (1 if k in ("towerd", "latency") else len(rows)),
              "changed binaries or duplicate observations")
    print("| Run | MGET | Traced | GET p99 µs | GET RTT p99 µs | Late GETs | MGET p99 µs | "
          "GET time behind prior reply | Refused SETs | Checked |")
    print("|---:|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for n, row in enumerate(rows, 1):
        d, _, p99 = verify(row, logs)
        mode = "Async" if row["info"]["async_mget"] else "Inline"
        traced = "Yes" if "exchanges" in row else "No"
        fraction = row["DISPATCH"]["blocked_ns"]/row["GET_SUM"]["elapsed_ns"]
        print(f'| {n} | {mode} | {traced} | {row["GET"]["p99_ns"]/1000:,.1f} | '
              f'{row["GET"]["rtt_p99_ns"]/1000:,.1f} | {d["late"]:,} | {p99/1000:,.1f} | '
              f'{fraction:.2%} | {row["CAPACITY"]["refused"]:,} | {row["checked"]:,} |')
    print()
    print("| Run | First stall | Owner | Ready ms | Before send ms | Call ms | Array CPU ms | "
          "Owner phase ms | Owner I/O ms | Target gap ms |")
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for n, row in enumerate(rows, 1):
        if "exchanges" not in row:
            continue

        def emit(op, owner, ready, sent, end, cpu):
            phase, io, target = overlaps(row, owner, sent, end)
            print(f"| {n} | {op} | {owner} | {ready/1e6:.3f} | {(sent-ready)/1e6:.3f} | "
                  f"{(end-sent)/1e6:.3f} | {cpu} | {phase/1e6:.3f} | {io/1e6:.3f} | {target/1e6:.3f} |")

        if row["exchanges"]:
            j, ready, sent, end = min(row["exchanges"], key=lambda e: e[1])
            key, write = stream(7820, 192000)[j]
            emit("SET" if write else "GET", layout(7820)[key], ready, sent, end, "–")
        previous = 0
        for j, (delay, elapsed) in enumerate(row["arrays"]["times"]):
            ready = max(j*PERIOD, previous)
            sent, end = j*PERIOD+delay, j*PERIOD+elapsed
            if end-ready >= PERIOD:
                emit("MGET", j%4, ready, sent, end, f'{row["call_cpu"][j]/1e6:.3f}')
                break
            previous = end
    print()
    print("| Run | Slow exchanges | Before send ≥5 ms | Of those, first on socket | "
          "Call ≥5 ms | Owner phase | Owner I/O | Target | None of the three |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for n, row in enumerate(rows, 1):
        if "exchanges" in row:
            print(f"| {n} | " + " | ".join(f"{v:,}" for v in counts(row)) + " |")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("results", type=Path, nargs="?")
    cli.add_argument("--collect", type=Path)
    cli.add_argument("--logs", type=Path)
    args = cli.parse_args()
    if args.collect:
        check(not args.results and not args.logs, "use --collect alone")
        for label in matched_mget_order():
            row = collect(args.collect, label)
            verify(row)
            print(json.dumps(row, separators=(",", ":")))
    else:
        check(args.results is not None, "expected results file")
        report([json.loads(s) for s in args.results.read_text().splitlines()], args.logs)
