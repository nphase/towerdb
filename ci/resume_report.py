# SPDX-License-Identifier: BUSL-1.1
"""Reconcile cursor progress, controller traffic and generation counts."""
import json
from pathlib import Path
import sys

from durable_report import check
from route_capacity import LIMIT, slice_pages


def combined_writes(stage, delta, step, final):
    writing = stage["action"] != "verify"
    check(stage["combine"] is writing and stage["mset_extents"] == delta, "repeated or missing extent")
    commits, commands = stage["mset_commits"], stage["mset_commands"]
    check(all(len(values) == 4 and all(type(n) is int and n >= 0 for n in values)
              for values in (commits, commands)), "invalid group counts")
    fresh = stage["action"] == "load"
    # The client stops in chunk two. Resume revisits every chunk except the first.
    chunks = 2 if fresh else (final - 1) // step
    for keys, groups, writes in zip(delta, commits, commands):
        # A one-command group contains 1..4 records and a two-command
        # group 5..7. Each worker leaves at most one tail per checkpoint.
        pairs = writes - groups
        check(0 <= pairs <= groups and groups + 4*pairs <= keys <= 4*groups + 3*pairs and
              7*groups - keys <= 6 * 8 * chunks, "impossible data command count")
    if stage["action"] == "resume":
        check(stage["report"]["msetnx_by_owner"] == commits, "resume publications")
    check(stage["controller_writes"] == [int(fresh) + c + d for c, d in zip(commits, commands)],
          "controller write operations")
    return commits


def validate(row):
    check(not row.get("incomplete"), "incomplete capacity drill")
    n, first, step = row["count"], row["first"], row["step"]
    combine = row.get("coalesce_mset", False)
    choices = ((262144, slice_pages(max(row["counts"]), 75), 65536),) if combine else (
        (16384, 32768, 4096), (1000000, 1048576, 65536))
    check(type(combine) is bool and not (combine and "starting" in row) and
          (n, row["pages_per_owner"], step) in choices
          and first + n == LIMIT and row["pages_per_owner"] == 4 * row["keys_per_owner"] + 8
          and sum(row["counts"]) == n and len(row["counts"]) == 4
          and 0 < min(row["counts"]) <= max(row["counts"]) <= row["keys_per_owner"],
          "population or geometry")
    stages = row["stages"]
    actions = [s["action"] for s in stages]
    if "starting" in row:
        initial = row["starting"]
        done = initial["done"]
        prior = initial["snapshot"]
        before = prior["keys"]
        partial = sum(before)
        check(len(before) == 4 and min(before) >= 0 and 0 <= done <= partial <= min(n, done+step)
              and (done == n or done % step == 0) and prior["generations"] == 4 + partial
              and prior["refusals"] == prior["checkpoints"] == prior["pages_written"] == 0,
              "bad starting state")
        check(actions == (["verify"] if done == n else ["resume", "verify"]), "wrong continuation")
    else:
        check(actions == ["load", "resume", "verify"], "missing or reordered stage")
        load = stages[0]
        partial, done = load["final"], load["done"]
        check(load["interrupt_ns"] > 0 and done == step < partial < 2 * step
              and partial >= step + step//2, "no partial chunk after last checkpoint")
        before = [0] * 4
    generations = 4 + sum(before)
    for stage in stages:
        fresh = stage["action"] == "load"
        snapshot = stage["snapshot"]
        counts = snapshot["keys"]
        end = partial if fresh else n
        check(stage["open_ns"] > 0 and stage["native_mtls"] == 1 and stage["initial"] == sum(before)
              and stage["final"] == end == sum(counts) and len(counts) == 4
              and (fresh or (counts == row["counts"] and stage["done"] == n))
              and all(a >= b for a, b in zip(counts, before)),
              "restart counts")
        for sample in ("open_kib", "end_kib"):
            usage = stage[sample]
            check(0 < usage["VmRSS"] <= usage["VmHWM"] <= stage["end_kib"]["VmHWM"], "RSS sample")
        # Each new value uses three data pages. Every publication adds
        # one descriptor, plus one initialization per owner on a fresh load.
        delta = [a-b for a, b in zip(counts, before)]
        commits = combined_writes(stage, delta, step, n) if combine else delta
        generations += sum(commits)
        expected = [4096 * (3*k + c + int(fresh)) for k, c in zip(delta, commits)]
        check(stage["controller_bytes"] == expected and sum(expected) == snapshot["pages_written"] * 4096
              and snapshot["refusals"] == snapshot["checkpoints"] == 0
              and snapshot["generations"] == generations, "controller or publication totals")
        before = counts
        if fresh:
            continue
        report = stage["report"]
        check(report["first"] == first and report["count"] == n and report["workers"] == 8
              and report["action"] == stage["action"] and report["elapsed_ns"] > 0
              and report["payload_bytes"] == n * 8192, "client report")
        if stage["action"] == "resume":
            check(report["checkpoint_keys"] == step and report["checkpointed_before"] == done
                  and report["reused"] == partial - done and report["written"] == n - partial,
                  "missing or repeated writes")


def report(row):
    validate(row)
    print("| Stage | Keys on open | Keys at end | Journal keys | Open s | Client s | Server RSS MiB at end | Device bytes written |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for s in row["stages"]:
        duration = s["interrupt_ns"] if s["action"] == "load" else s["report"]["elapsed_ns"]
        print(f'| {s["action"]} | {s["initial"]:,} | {s["final"]:,} | {s["done"]:,} | '
              f'{s["open_ns"]/1e9:,.3f} | {duration/1e9:,.3f} | {s["end_kib"]["VmRSS"]/1024:,.1f} | '
              f'{sum(s["controller_bytes"]):,} |')


if __name__ == "__main__":
    path = (Path(sys.argv[1]) if len(sys.argv) > 1 else
            Path(__file__).resolve().parents[1] / "docs/results/docker-resume-million.json")
    report(json.loads(path.read_text()))
