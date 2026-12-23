# SPDX-License-Identifier: BUSL-1.1
"""Diagnose an unconfirmed read drain. Never split its controller bytes at resumption."""
import argparse
import json
from pathlib import Path

from drain_report import reconcile
from durable_report import check
import read_interval
from read_interval_report import duty_table, match_windows, phase_table, tail_table, timing_table
from reclaim_reads_report import DRAIN_MS, cleaning_plan, turnover_timing, validate
from stream_check import verify


def inspect(folder, order):
    """Require a failed comparison, complete restart scans and final settlement."""
    check(order in read_interval.DUTY_ORDERS, "expected paired read duty trials")
    trials = []
    baseline = None
    for i, mode in enumerate(order, 1):
        path = folder / f"{i}-{mode}"
        row = json.loads((path/"verified.json").read_text())
        log = path/"stream.txt"
        stream = verify(log, deadlines=True, timing=True)
        timing = stream.pop("timing")
        plan = stream["live"]
        check(row["reclaim_idle_ms"] == DRAIN_MS and "placement" not in row
              and "read_seconds" in plan and "routing" not in stream, "unexpected duty configuration")
        inputs = (row["load"], row["hashes"], row["initial"], stream["digest"], plan, stream["seconds"])
        if baseline is None:
            baseline = inputs
        check(inputs == baseline, "changed initial images or schedules")
        summary = validate(row, stream, False, paced=True, settled=True, extra_room=True)
        trial = reconcile(dict(summary, trial=path.name, keys=plan["count"], seconds=stream["seconds"]), row)
        trial["turnover"] = turnover_timing(log, plan, row["pages_per_owner"], plan["rate"])
        half = cleaning_plan(dict(plan, commands=plan["commands"]//2),
                             dict(row["load"]["routing"], ring_start_pct=row["trial_pct"]), plan["rate"])
        pending = read_interval.observed_pending(row, stream, half)
        evidence = row["read_interval"]
        last = evidence["samples"][-1]
        confirmed = None
        if pending:
            # A live controller can advance between INFO and the RPC.
            # Never count these samples as a settled write boundary.
            for j, (owner, sampled, final) in enumerate(zip(last["owners"], evidence["written"],
                                                            row["controller_bytes"], strict=True)):
                check(type(sampled) is int and sampled % 4096 == 0
                      and 3*last["sets"][j] <= owner["pages_written"] <= sampled//4096
                      and sampled <= final and owner["ring_relocated_pages"] % 3 == 0
                      and owner["ring_relocated_pages"] <= owner["pages_written"],
                      "invalid controller bytes during drain")
        else:
            confirmed = read_interval.verify(row, stream, trial, half)["confirmed_ns"]
        trigger = trial["bounds"]["trigger_pages"]
        release = sum(max(0, o["ring_data_pages"] - trigger + 1) for o in last["owners"])
        duty = read_interval.check_pauses(row, mode)
        delay = dict(timing["late_gets"], after_get=timing["after_get"], after_set=timing["after_set"])
        trial["read_interval"] = dict(phases=stream["phases"], delay=delay,
                                      duty=duty, pending=pending,
                                      release=release, confirmed_ns=confirmed,
                                      observed_ns=last["end_ns"]-stream["phases"][0]["last_set_ns"])
        trials.append(trial)
    check(any(t["read_interval"]["pending"] for t in trials), "no pending cleanup to diagnose")
    match_windows(folder, trials, order)
    return trials


def tables(trials):
    yield "| Run | Last sample s | Pending owners | Pages to release | Idle confirmed s | Final stale pages | Total controller bytes |"
    yield "|---|---:|---|---:|---:|---:|---:|"
    for t in trials:
        r = t["read_interval"]
        owners = ", ".join(map(str, r["pending"])) or "none"
        idle = "unconfirmed" if r["confirmed_ns"] is None else f'{r["confirmed_ns"]/1e9:.2f}'
        yield (f'| {t["trial"]} | {r["observed_ns"]/1e9:.3f} | '
               f'{owners} | {r["release"]:,} | {idle} | {t["settlement"]["stale_pages"]:,} | {t["write_bytes"]:,} |')
    yield ""
    yield from phase_table(trials)
    yield ""
    yield from timing_table(trials)
    yield ""
    yield from tail_table(trials)
    yield ""
    yield from duty_table(trials)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("order", choices=read_interval.DUTY_ORDERS)
    args = parser.parse_args()
    print("INCOMPLETE comparison. No settled write boundary.\n")
    print("\n".join(tables(inspect(args.folder, args.order))))
