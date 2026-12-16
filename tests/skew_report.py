# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the published cache and commit trials and reject inconsistent measurements."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from reactor_report import (DATA, PUBLICATION, SKEW, parse, report_data, report_publication,
                            report_queue, report_skew, report_stalls)


def verify(path, modes, initial=1):
    log = path.read_text()
    rows, clean = parse(log, modes, initial)
    assert "\n".join(clean) + "\n" == log
    total = sum(row[op]["samples"] for row in rows.values() for op in ("GET", "SET"))
    assert total == 2 * len(modes) * 44000
    errors = [("cache_mib:64", "cache_mib:0")]
    if modes == PUBLICATION:
        errors += [
            ("overlap_reads:1", "overlap_reads:0"),
            ("async_commits:5266", "async_commits:5265"),
            ("reactor_gets_completed_during_commit:0", "reactor_gets_completed_during_commit:1"),
            ("commit_queue_stops:0", "commit_queue_stops:1"),
            ("gets_during_commit:0", "gets_during_commit:1"),
        ]
    first = next(iter(rows.values()))
    if modes == DATA:
        errors += [
            ("overlap_reads:1", "overlap_reads:0"),
            ("async_data_writes:5266", "async_data_writes:5265"),
            ("async_data_pages:15798", "async_data_pages:15797"),
            ("reactor_gets_completed_during_data:", "reactor_gets_completed_during_data:999999"),
        ]
        if "GET_LATE" in first:
            errors += [
                ("async_writes:0", "async_writes:1"),
                ("GET_LATE dispatch_only=", "GET_LATE dispatch_only=99999"),
                ("reactor_active_ge250us:", "reactor_active_ge250us:99999999"),
                ("reactor_slot_count:", "reactor_slot_count:99999"),
                ("reactor_maintenance_count:", "missing:"),
            ]
    if "reactor_queue_peak" in first:
        errors += [
            ("reactor_queue_depth:0", "reactor_queue_depth:1"),
            ("reactor_queue_peak:", "reactor_queue_peak:17"),
            ("reactor_commands_deferred:", "reactor_commands_deferred:99999"),
            ("reactor_queue_depth:0\n", ""),
        ]
    for original, incorrect in (
        ("GET_HOT samples=6197", "GET_HOT samples=6198"),
        ("GET_COLD_SUM dispatch_ns=", "GET_COLD_SUM dispatch_ns=999"),
        (f"commit_generations:{initial + 5266}", f"commit_generations:{initial + 5265}"),
        ("async_gets:6830", "async_gets:6829"),
        *errors,
        ("hot_percent=90", "hot_percent=91"),
        (" p50_ns=", " p50_ns=999999999"),
        (f"CASE {modes[-1]} 2", "CASE unknown 2"),
    ):
        assert original in log
        try:
            parse(log.replace(original, incorrect, 1), modes, initial)
        except ValueError:
            continue
        raise AssertionError(f"accepted inconsistent {original}")
    return rows


def check_tables(report, rows):
    output = StringIO()
    with redirect_stdout(output):
        report(rows)
    assert output.getvalue().strip() in (root / "docs/performance.md").read_text()


for source in ("docker", "gce"):
    rows = verify(root / f"docs/results/{source}-reactor-skew.txt", SKEW)
    if source == "gce":
        check_tables(report_skew, rows)

verify(root / "docs/results/docker-reactor-publication.txt", PUBLICATION)
verify(root / "docs/results/gce-reactor-publication-before.txt", PUBLICATION)
rows = verify(root / "docs/results/gce-reactor-publication.txt", PUBLICATION, 117786)
check_tables(report_publication, rows)
rows = verify(root / "docs/results/docker-reactor-queue.txt", PUBLICATION)
check_tables(report_queue, rows)


verify(root / "docs/results/docker-reactor-data.txt", DATA)
verify(root / "docs/results/docker-reactor-stalls.txt", DATA)
rows = verify(root / "docs/results/docker-reactor-stalls-repeat.txt", DATA)
check_tables(report_data, rows)
check_tables(report_stalls, rows)
