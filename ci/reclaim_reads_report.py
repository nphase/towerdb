# SPDX-License-Identifier: BUSL-1.1
"""Reconcile SPDK source read counts, the client stream, and post-restart verification."""
import argparse
import json
from pathlib import Path
import re
import sys

from durable_report import check
from insert_report import load_bounds
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
from live_schedule import Versions
from stream_check import verify


def idle(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    check(len(rows) == 4, "incomplete idle comparison")
    for row, runtime, merged in zip(rows, ["native"] * 2 + ["seastar"] * 2, [False, True] * 2):
        check(row["runtime"] == runtime and row["combined"] is merged and row["observed_ns"] > 0
              and row["commits"] == 256 and row["pages"] == 6542 and row["verified"] == 1023
              and row["reads"] == (256 if merged else 1023), "wrong idle comparison")
    return rows


def validate(row, stream, merged):
    plan = stream["live"]
    recovery, load, state = row["recovered"], row["load"], row["before"]
    count = plan["count"]
    check(stream["commands"] == 3000 * stream["seconds"] and plan["owners"] == 4
          and plan["first"] + count == 100_000_000_000 and plan["ttl_ms"] == 100
          and row["combined"] is merged and row["reopen_pct"] == 95, "wrong comparison settings")
    check(all(recovery[k] == value for k, value in stream.items() if k != "checked"),
          "timing or digest mismatch")
    coverage = Versions(count, stream["commands"]).coverage(plan["ttl_ms"])
    check(all(coverage[k] == recovery[k] for k in ("persistent", "expired"))
          and recovery["checked"] == load["written"] == count and load["first"] == plan["first"]
          and load["payload_bytes"] == 8192 * count and recovery["recovery_scan_ns"] > 0
          and row["reopen_ns"] > 0, "missing or wrong recovered data")
    owners = load["routing"]["observed_keys"]
    groups = load["msetnx_by_owner"]
    low, high, *_ = load_bounds(count, 4, load["workers"], load["checkpoint_keys"])
    check(load["action"] == "load" and load["count"] == count and load["elapsed_ns"] > 0
          and load["reused"] == load["checkpointed_before"] == 0
          and len(groups) == 4 and low <= sum(groups) <= high
          and all(0 <= g <= n <= 7 * g for g, n in zip(groups, owners)), "invalid grouped load")
    check(len(owners) == 4 and sum(owners) == count and owners == load["routing"]["expected_keys"]
          and load["routing"]["ring_start_pct"] == 75
          and load["routing"]["pages_per_shard"] == row["pages_per_owner"]
          and state["cache_mib"] == state["storage_refusals"] == 0
          and coverage["persistent"] <= state["keys"] <= count, "capacity or admission")
    check(len(row["hashes"]) == len(set(row["hashes"])) == 4 and all(re.fullmatch(r"[a-f0-9]{64}", s) for s in row["hashes"]),
          "missing image hash")
    start, end = row["initial"], row["final"]
    for phase in (start, end):
        for k in ("bytes_read", "bytes_written", "num_read_ops"):
            values = phase[k]
            check(len(values) == 4 and all(type(n) is int and n >= 0 and
                  (k == "num_read_ops" or n % 4096 == 0) for n in values), "invalid controller counters")
    check(sum(start["bytes_written"]) == 0 and end["bytes_written"] == row["controller_bytes"]
          and sum(end["bytes_written"]) >= state["pages_written"] * 4096 > 0
          and sum(end["bytes_read"]) >= state["pages_read"] * 4096 > sum(start["bytes_read"])
          and len(row["recovery_bytes"]) == 4 and all(n >= 0 and n % 4096 == 0 for n in row["recovery_bytes"]),
          "controller accounting")
    # All accepted SETs include an 8-byte key and 8 KiB value and need
    # three pages. Descriptors, expiry and relocation add to this minimum.
    writes = coverage["sets"]
    written = sum(end["bytes_written"])
    check(written >= 3 * writes * 4096, "missing foreground write traffic")
    check(len(row["cleaner"]) == 4, "missing owner")
    for i, owner in enumerate(row["cleaner"]):
        commands, saved, commits = (owner[k] for k in ("reads", "reads_saved", "commits"))
        # Up to two physical pieces at wrap and five logical sources. INFO
        # can sample one additional submitted slice before its publication.
        check(0 <= commits <= commands <= (commits + 1) * (2 if merged else 5)
              and 0 <= saved <= 3 * commands and (merged or not saved)
              and 0 <= owner["writes"] <= 2 * commits, "invalid owner counts")
        # Before the first timed arrival, MGET and PTTL each inspect
        # every sealed three-page record. There is no page cache here.
        issued = end["num_read_ops"][i] - start["num_read_ops"][i]
        pages = (end["bytes_read"][i] - start["bytes_read"][i]) // 4096
        check(start["bytes_read"][i] >= owners[i] * 3 * 4096
              and 0 < start["num_read_ops"][i] <= start["bytes_read"][i] // 4096
              and commands + 2 * owners[i] <= issued <= pages
              and pages >= 6 * owners[i] + commands + saved, "missing device traffic")
    totals = {k: sum(owner[k] for owner in row["cleaner"]) for k in ("reads", "reads_saved", "commits")}
    check(totals["commits"] == state["checkpoints"] > 0 and bool(totals["reads_saved"]) == merged,
          "no cleaning or inconsistent publications")
    deadlines = stream["deadlines"]
    check((deadlines["drain_ns"] > 0) == (deadlines["final_backlog"] > 0), "drain mismatch")
    return dict(**totals, gets=coverage["gets"], sets=writes,
                p99_ms=stream["get_p99_ns"] / 1e6, p999_ms=stream["get_p999_ns"] / 1e6,
                set_p99_ms=deadlines["set_p99_ns"] / 1e6, late=stream["late_gets"],
                missed=deadlines["missed_seconds"], expired=coverage["expired"],
                peak_backlog=stream["peak_backlog"], final_backlog=deadlines["final_backlog"],
                drain_ms=deadlines["drain_ns"] / 1e6,
                effective_rate=stream["commands"] / (stream["seconds"] + deadlines["drain_ns"] / 1e9),
                target_reads=sum(end["num_read_ops"]) - sum(start["num_read_ops"]),
                read_bytes=sum(end["bytes_read"]) - sum(start["bytes_read"]),
                write_bytes=written, controller_write_ratio=written / (writes * (8 + 8192)))


def compare(folder, order):
    baseline = None
    results = []
    for i, mode in enumerate(order, 1):
        path = folder / f"{i}-{mode}"
        row = json.loads((path/"verified.json").read_text())
        stream = verify(path/"stream.txt", deadlines=True)
        summary = validate(row, stream, mode == "B")
        inputs = (row["load"], row["hashes"], row["initial"], stream["digest"], stream["seconds"])
        if baseline is None:
            baseline = inputs
        check(inputs == baseline, "different initial images or schedules")
        results.append(dict(trial=path.name, keys=stream["live"]["count"],
                            seconds=stream["seconds"], **summary))
    return results


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("order", choices=["AB", "BA", "ABBA", "BAAB"])
    args = cli.parse_args()
    for trial in compare(args.folder, args.order):
        print(json.dumps(trial))
