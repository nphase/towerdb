# SPDX-License-Identifier: BUSL-1.1
"""Reconcile the completion cutoff, drain and cold scans on both pairs of mixed minutes."""
import json
from pathlib import Path
import sys

from durable_report import check
from insert_report import churn_traffic
import mset_report
import mset_restore
import resume_report
from live_schedule import sets_per_span, writes
from stream_check import fields, verify


def timed(row, stream, path):
    recovered = row["recovered"]
    check(stream["commands"] == 180000 and stream["seconds"] == 60 and
          stream["deadlines"]["gets"] == 153000 and len(stream["completed_per_lane"]) == 20 and
          all(recovered[k] == v for k, v in stream.items() if k != "checked"), "wrong schedule")
    check(recovered["checked"] == 16000 == row["load"]["written"] and row["mset_load"]["combine"]
          and row["before"]["storage_refusals"] == row["before"]["cache_mib"] == 0
          and row["before"]["checkpoints"] > 0, "wrong population or policy")
    check(row["traffic"] == churn_traffic(row["load"], recovered, row["traffic"]["load_bytes"],
                                          row["controller_bytes"]), "controller writes")
    counts = recovered["owner_counts"]
    # A reply verified after second 60 cannot count toward the offered rate.
    completed = stream["completed_per_lane"]
    acked = sum(writes(i, rounds) for i, rounds in enumerate(completed))
    gets = sum(completed) - acked
    left = 180000 - sum(completed)
    check(acked == sum(counts["sets_in_window"]) and sum(counts["sets"]) == 27000
          and min(counts["sets_in_window"]) >= sets_per_span(row["pages_per_owner"])
          and recovered["turnover"]["in_window"] and left == recovered["deadlines"]["final_backlog"],
          "wrong deadline coverage")
    windows = [fields(line.split()[1:]) for line in path.read_text().splitlines() if line.startswith("WINDOW ")]
    check(len(windows) == 60 and all(w["gets"] == 2550 and w["sets"] == 450 for w in windows),
          "missing scheduled requests")
    return dict(gets=gets, sets=acked, peak=stream["peak_backlog"], left=left,
                seconds=sum(w["backlog"] >= 3000 for w in windows),
                drain_ns=stream["deadlines"]["drain_ns"], p99_ns=stream["get_p99_ns"])


def report(repeat):
    results = mset_report.RESULTS
    live = json.loads((results/"insert-counts-live.json").read_text())
    pairs = mset_report.read("runs.jsonl", repeat)
    mset_report.validate(pairs, live)
    mset_report.validate_cuts(mset_report.read("cuts.jsonl", repeat))
    resume, = mset_report.read("resume.jsonl", repeat)
    resume_report.validate(resume)
    print("| Minute | GET p99 ms | Peak backlog | Seconds ending ≥3,000 behind | GETs by 60 s | SETs by 60 s | Remaining | Drain ms |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    original = results/"docker-mset-churn"
    cases = (("Original", original.with_suffix(".txt"), original.with_suffix(".json"), results/"mset-restore"),
             ("Repeat", repeat/"mixed/stream.txt", repeat/"mixed/verified.json", repeat/"replacements"))
    for name, path, record, directory in cases:
        rows, stream = mset_restore.load(directory)
        mset_restore.validate(rows, stream)
        for index, data in enumerate(((json.loads(record.read_text()), verify(path, deadlines=True), path),
                                      (rows[0], stream, directory/"stream.txt")), 1):
            t = timed(*data)
            print(f'| {name} {index} | {t["p99_ns"]/1e6:,.2f} | {t["peak"]:,} | {t["seconds"]} | '
                  f'{t["gets"]:,} | {t["sets"]:,} | {t["left"]:,} | {t["drain_ns"]/1e6:,.2f} |')


if __name__ == "__main__":
    report(Path(sys.argv[1]) if len(sys.argv) > 1 else mset_report.RESULTS/"mset-repeat")
