# SPDX-License-Identifier: BUSL-1.1
"""Reconcile forced descriptor writes with cold replay, client clocks and target counters."""
import argparse
import gzip
import hashlib
import json
from pathlib import Path

from durable_report import check
from flush_report import read, series
from flush_trace import BUDGET, CLIENT, FLOOR, NS, RATE, START
from nvme_activity import queue_activity


ARCHIVE = Path(__file__).resolve().parents[1]/"docs/results/descriptor-fua"
# Preserve the original inconsistent INFO result. Never accept a different
# mismatch, or infer a relocation/expiry breakdown from the torn sample.
SPLIT_SAMPLE = "507482c2e2a797da4de470f61eb35d2e1102f16c7f877f655e4d77a5fa7a4d88"


def faults(folder):
    transport = read(folder/"transport.json")
    check(transport == dict(refusals=6, bytes_written=[0]*4), "unsafe transport")
    rows = [json.loads(line) for line in (folder/"faults.jsonl").read_text().splitlines()]
    expected = []
    for runtime in ("native", "seastar"):
        for fua in (True, False):
            for failure in (None, "submit1", "complete1", "submit2", "complete2"):
                first = failure in ("submit1", "complete1")
                # A failed FUA submission never sends the new descriptor.
                # A completion fault is injected after the real write.
                old = first or (fua and failure == "submit2")
                expected.append(dict(runtime=runtime, fua=fua, fault=failure, errors=int(bool(failure)),
                                     ops="WF" if first else "WFP" if fua else "WFWF",
                                     acknowledged=failure is None, recovered="old" if old else "new"))
    check(rows == expected, "fault or acknowledgment mismatch")


def commands(row, trace):
    """Account for a possibly interrupted publication on each owner."""
    fua = row["descriptor_fua"]
    expected = [s["generation"]-1-n for s, n in zip(row["audit"]["start"], row["load"]["msetnx_by_owner"])]
    check(len(expected) == 4 and min(expected) > 0, "cold publication count")
    commits = sum(expected)
    _, writes, flushes, _, _ = queue_activity(1, row["initial"], row["final"])
    # One data barrier may have completed without a descriptor. With
    # separate flushes a visible descriptor may lack its final flush.
    diff = flushes - commits * (1 if fua else 2)
    check((0 if fua else -4) <= diff <= 4 and writes >= commits, "unexpected barrier count")
    if trace is not None:
        full = [(a+b)//2 for a, b in zip(trace["flushes"], trace["forced"])]
        check(len(full) == 4 and sum(full) == trace["descriptors"] and
              all(n <= k <= n+(not fua) for n, k in zip(full, expected)) and
              trace["forced"] == (full if fua else [0]*4), "incomplete descriptor trace")
        check(0 < trace["descriptor_p99"] <= trace["descriptor_max"] <= trace["descriptor_ns"] <=
              sum(full)*trace["descriptor_max"], "descriptor timing bounds")
    return commits, flushes


def pauses(folder):
    runs = [json.loads(s) for s in (folder/"pauses.jsonl").read_text().splitlines()]
    check([r["fua"] for r in runs] == [False, True], "missing pause")
    for run in runs:
        event, sample = run["captures"]
        owner, observer = run["owner"], run["observer"]
        check(event["phase"] == "run" and event["elapsed_seconds"] >= 5 and
              0 <= owner < 4 and 0 <= observer < 4 and observer != owner and
              sample["storage_refusals"] == 0 and sample[f"reactor_{owner}_publishing"] == 1
              and sample[f"reactor_{owner}_async_commits"] == 0, "not pending at timeout")
        check("".join(k for k, _ in run["ops"]) == ("WFP" if run["fua"] else "WFWF")
              and run["ops"][-1][1] >= 4*NS and run["confirmed"] is False and run["recovered_bytes"] == 8192,
              "wrong command order or outcome")
        stats = sample["nvme"]
        check(len(stats) == 4 and all(len(s) == 36 for s in stats) and
              sum(v for s in stats for k, v in s.items() if k.endswith("_pending")) == 1,
              "expected one pending command")
        kind = "descriptor" if run["fua"] else "flush"
        before, after = stats[owner], run["final"]
        # The first flush may itself have exceeded the slow threshold.
        # Require exactly the delayed operation to cross it after capture.
        check(before[kind+"_pending"] == 1 and before[kind+"_oldest_ns"] >= 4*NS and
              after[kind+"_pending"] == 0 and after[kind+"_slow"] == before[kind+"_slow"]+1
              and 0 <= before[kind+"_slow"] <= before[kind+"_commands"] == int(not run["fua"])
              and after[kind+"_commands"] == before[kind+"_commands"]+1
              and after[kind+"_max_ns"] >= before[kind+"_oldest_ns"] and
              after["descriptor_commands"] == after["data_commands"] == 1 and
              after["flush_commands"] == 2-run["fua"], "missed delayed completion")
    return runs


def samples(path, fixed=True):
    runs = [json.loads(line) for line in path.read_text().splitlines()]
    check([r["fua"] for r in runs] == [False, True] and runs[0]["binary"] == runs[1]["binary"],
          "sampling fixture changed")
    for r in runs:
        check(r["sets"] == 4096 and r["checked"] == 64 and 10 < r["changes"] <= r["samples"]
              and r["cleanings"] > 0 and 0 <= r["mismatches"] <= r["samples"] and
              (r["mismatches"] == r["largest"] == 0 if fixed else min(r["mismatches"], r["largest"]) > 0),
              "page sampling regression")
    return runs


def traffic(row):
    # At the INFO snapshot, every SET is acknowledged. Each SET writes
    # three data pages. A group gets one descriptor. A SET joined to
    # cleanup uses the cleaner descriptor already counted below. For this
    # workload an expiry batch fits a single page plus its descriptor.
    # Reconcile the inferred expiry count with the generation counter.
    before = row["before"]
    owners = row["owners"]
    sets = row["recovered"]["owner_counts"]["sets"]
    groups = sum(o["async_commits"] for o in owners)
    cleaner = sum(o["ring_async_commits"] for o in owners)
    pages = sum(o["ring_relocated_pages"] for o in owners)
    expiry = 0
    check(len(sets) == len(owners) == len(row["controller_bytes"]) == 4 and
          cleaner == before["checkpoints"] and sum(o["pages_written"] for o in owners) == before["pages_written"],
          "different INFO snapshots")
    for n, o, size in zip(sets, owners, row["controller_bytes"]):
        shared = o["reclaim_sets"] if row.get("joining") else 0
        check(n == o["async_commits"]+o["joined_sets"]+shared and 0 < o["async_commits"] <= n
              and 0 <= shared <= o["ring_async_commits"]
              and size % 4096 == 0 and size//4096 >= o["pages_written"], "owner SET or page mismatch")
        rest = (o["pages_written"] - 3*n - o["ring_relocated_pages"] -
                o["async_commits"] - o["ring_async_commits"])
        check(rest >= 0 and rest % 2 == 0, "invalid expiry remainder")
        expiry += rest//2
    limit = 3*((row["recovered"]["commands"]//20 + 15)//16)
    check(0 <= expiry <= limit and before["commit_generations"] ==
          4 + sum(row["load"]["msetnx_by_owner"]) + groups + cleaner + expiry,
          "inconsistent publication totals")
    total = sum(row["controller_bytes"])//4096
    return groups, cleaner, pages, expiry, total-before["pages_written"], total/(2*sum(sets))


def replay_gets(raw):
    # Rebuild each socket's sequential wait. The original send is split
    # into time awaiting the prior response and local dispatch work.
    # Preserve the original GET processing intervals without reordering.
    last, free, direct = [0]*20, [0]*20, [0]*20
    samples = {key: [] for key in ("actual", "free_sets", "direct_gets", "rtt")}
    for slot, (sent, end, _, _) in enumerate(CLIENT.iter_unpack(memoryview(raw)[START.size:])):
        turn, lane = divmod(slot, 20)
        due = slot*NS//RATE
        start = max(due, last[lane])
        check(start <= sent <= end, "overlapping socket exchanges")
        last[lane] = end
        if (lane+turn) % 20 in (0, 7, 14):
            # A zero-cost SET still waits its turn. Its due time precedes
            # the next GET, so advancing the free time to due is optional.
            continue
        free[lane] = max(due, free[lane]) + (end-start)
        direct[lane] = max(due, direct[lane]) + (end-sent)
        samples["actual"].append(end-due)
        samples["free_sets"].append(free[lane]-due)
        samples["direct_gets"].append(direct[lane]-due)
        samples["rtt"].append(end-sent)
    result = dict(gets=len(samples["actual"]), client_sha256=hashlib.sha256(raw).hexdigest())
    for name, values in samples.items():
        values.sort()
        result[name] = dict(p99=values[(99*len(values)-1)//100],
                            late=sum(n >= BUDGET for n in values), long=sum(n >= FLOOR for n in values))
    return result


def sensitivity(arm, r, t, replay):
    path = arm/"sensitivity.json"
    if replay:
        with gzip.open(arm/"client.bin.gz", "rb") as f:
            result = replay_gets(f.read())
        if not path.exists():
            path.write_text(json.dumps(result, sort_keys=True)+"\n")
        check(read(path) == result, "sensitivity replay mismatch")
    s = read(path)
    check(s["client_sha256"] == t["client_sha256"] and s["gets"] == r["deadlines"]["gets"]
          and s["actual"]["late"] == r["late_gets"] and s["actual"]["long"] == t["tail"]["scheduled"]
          and s["rtt"]["long"] == t["exchange"]["GET"]["slow"], "different arrival history")
    for field in ("p99", "late", "long"):
        check(0 <= s["rtt"][field] <= s["direct_gets"][field] <= s["free_sets"][field]
              <= s["actual"][field], "impossible sensitivity ordering")
    return s


def initiator(row, trace):
    """Reconcile a live INFO sample with the final target counters and clocks."""
    samples = row["nvme"]
    kinds = ("read", "data", "descriptor", "flush")
    check(len(samples) == 4 and set(trace["service"]) == set(kinds), "missing NVMe counts")
    result = {k: dict(commands=0, slow=0, gaps=0, maximum=0, physical=0) for k in kinds}
    for i, sample in enumerate(samples):
        barriers = trace["flushes"][i] + trace["forced"][i]
        descriptors = barriers//2 + (barriers%2)*trace["tail_writes"][i]
        totals = dict(read=trace["reads"][i]-row["initial"]["num_read_ops"][i],
                      data=trace["writes"][i]-descriptors, descriptor=descriptors,
                      flush=trace["flushes"][i])
        check(len(sample) == 36 and all(type(n) is int and n >= 0 for n in sample.values()),
              "invalid command sample")
        for k in kinds:
            c = {name.removeprefix(k+"_"): v for name, v in sample.items() if name.startswith(k+"_")}
            # The sample is taken before process termination. Later
            # background commands can appear only on the target.
            check(len(c) == 9 and 0 < c["commands"] <= totals[k] and
                  c["slow_gap"] <= c["late_gap"] <= c["late"] <= c["commands"] and
                  0 <= c["slow"]-c["slow_gap"] <= c["late"]-c["late_gap"] and
                  0 < c["max_ns"] <= c["total_ns"] <= c["max_ns"]*c["commands"] and
                  (c["max_ns"] >= BUDGET) == bool(c["late"]) and
                  (c["max_ns"] >= 5_000_000) == bool(c["slow"]), "invalid initiator counters")
            s = result[k]
            s["commands"] += c["commands"]
            s["slow"] += c["slow"]
            s["gaps"] += c["slow_gap"]
            s["maximum"] = max(s["maximum"], c["max_ns"])
            s["physical"] += totals[k]
    for k, s in result.items():
        target = trace["service"][k]
        check(s["physical"] == target["commands"] >= target["slow"] >= target["long"] >= 0
              and (target["maximum"] >= FLOOR) == bool(target["long"])
              and (target["maximum"] >= 5_000_000) == bool(target["slow"]), "wrong target service counts")
    return result


def study(folder, pilot=False, replay=False, pair=False):
    runs = series(folder, pilot=pilot, replay=replay, descriptor=True, pair=pair)
    result = {}
    for name, (r, get, trace) in runs.items():
        if get is None:
            result[name] = None
            continue
        row = read(folder/name/"verified.json")
        check(type(row["descriptor_fua"]) is bool and row["target_mode"] == "aio", "comparison flags")
        n, flushes = commands(row, trace)
        if trace is not None:
            trace["sensitivity"] = sensitivity(folder/name, r, trace, replay)
        if pair:
            trace["initiator"] = initiator(row, trace)
        stats = None
        if hashlib.sha256((folder/name/"verified.json").read_bytes()).hexdigest() == SPLIT_SAMPLE:
            check(name == "8-A" and sum(o["pages_written"] for o in row["owners"]) ==
                  row["before"]["pages_written"]+4, "wrong historical discrepancy")
        else:
            stats = traffic(row)
        result[name] = (r, get, trace, n, flushes, stats)
    return result


def report(runs):
    print("| Run | GET p99 ms | Dispatch p99 ms | Reply p99 ms | SETs by cutoff | Backlog | Drain ms | Turnover by cutoff |")
    print("|---|---:|---:|---:|---:|---:|---:|---|")
    for name, data in runs.items():
        if data is None:
            print(f"| {name} | Failed | — | — | — | — | — | — |")
            continue
        r, get = data[:2]
        d = r["deadlines"]
        print(f'| {name} | {r["get_p99_ns"]/1e6:,.3f} | {get["dispatch_p99_ns"]/1e6:,.3f} | '
              f'{get["rtt_p99_ns"]/1e6:,.3f} | {sum(r["owner_counts"]["sets_in_window"]):,} | '
              f'{d["final_backlog"]:,} | {d["drain_ns"]/1e6:,.2f} | {"yes" if r["turnover"]["in_window"] else "no"} |')
    print()
    print("| Run | New generations | Flushes | Forced writes | Descriptor p99 ms | Max ms | Late GETs | Waiting on prior reply at 250 µs |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for name, data in runs.items():
        if data is None:
            print(f"| {name} | Failed | — | — | — | — | — | — |")
            continue
        r, _, t, n, flushes, _ = data
        tail = "— | — | —" if not t else (f'{sum(t["forced"]):,} | {t["descriptor_p99"]/1e6:,.3f} | '
                                         f'{t["descriptor_max"]/1e6:,.3f}')
        blocked = f'{t["deadline"]["blocked"]:,}' if t else "—"
        print(f'| {name} | {n:,} | {flushes:,} | {tail} | {r["late_gets"]:,} | {blocked} |')
    print()
    print("| Run | Actual p99 ms | Free SETs p99 ms | Also remove dispatch p99 ms | GET RTT p99 ms | ≥47.186 ms actual | ≥47.186 ms with free SETs | ≥47.186 ms RTT |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for name, data in runs.items():
        if data and data[2]:
            s = data[2]["sensitivity"]
            ranks = " | ".join(f'{s[k]["p99"]/1e6:,.3f}' for k in ("actual", "free_sets", "direct_gets", "rtt"))
            counts = " | ".join(f'{s[k]["long"]:,}' for k in ("actual", "free_sets", "rtt"))
            print(f"| {name} | {ranks} | {counts} |")
    print()
    print("| Run | SET groups | Cleanup commits | Relocated pages | Inferred expiry commits | Extra pages at stop | Controller bytes per payload byte |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    for name, data in runs.items():
        if data and data[5] is None:
            print(f"| {name} | Inconsistent INFO | — | — | — | — | — |")
        elif data:
            groups, cleanup, pages, expiry, extra, ratio = data[5]
            print(f"| {name} | {groups:,} | {cleanup:,} | {pages:,} | {expiry:,} | {extra:,} | {ratio:.2f} |")
    if any(data and data[2] and "initiator" in data[2] for data in runs.values()):
        print()
        print("| Run | Command | Completed at INFO | ≥5 ms | ≥5 ms with all polls <250 µs apart | Target commands | Target ≥5 ms | Target ≥47.186 ms |")
        print("|---|---|---:|---:|---:|---:|---:|---:|")
        for name, data in runs.items():
            if data:
                for k, c in data[2]["initiator"].items():
                    t = data[2]["service"][k]
                    print(f'| {name} | {k} | {c["commands"]:,} | {c["slow"]:,} | {c["slow"]-c["gaps"]:,} | '
                          f'{t["commands"]:,} | {t["slow"]:,} | {t["long"]:,} |')


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path, nargs="?", default=ARCHIVE)
    cli.add_argument("--replay", action="store_true")
    kind = cli.add_mutually_exclusive_group()
    kind.add_argument("--pilot", action="store_true")
    kind.add_argument("--pair", action="store_true")
    args = cli.parse_args()
    faults(args.folder)
    pauses(args.folder)
    samples(args.folder/"samples.jsonl")
    name = "pilot" if args.pilot else "pair" if args.pair else "minute"
    rows = study(args.folder/name, args.pilot, args.replay, args.pair)
    report(rows)
    if not all(rows.values()):
        print("Interrupted trials failed the performance check. Their cold scans were verified separately.")
