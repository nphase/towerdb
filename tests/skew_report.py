# SPDX-License-Identifier: BUSL-1.1
"""Reproduce the published cache and commit trials and reject inconsistent measurements."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from get_report import parse as parse_get, report as report_get
from network_report import parse as parse_network, report as report_network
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

# Preserve LOAD rows when present and reject partial historical conversions.
base = (root / "docs/results/docker-reactor-stalls-repeat.txt").read_text()
annotated = []
for line in base.splitlines():
    annotated.append(line)
    if line.startswith("keys="):
        total = 8000 if " rate=1000 " in line else 36000
        annotated.append(f"LOAD completed={total} in_window={total} drain_ns=0")
log = "\n".join(annotated) + "\n"
rows, clean = parse(log, DATA)
assert clean == annotated and all("LOAD" in r for r in rows.values())
load = "LOAD completed=8000 in_window=8000 drain_ns=0\n"
for incorrect in ("", load * 2, load.replace("8000", "8001"), load.replace("ns=0", "ns=7")):
    try:
        parse(log.replace(load, incorrect, 1), DATA)
    except ValueError:
        continue
    raise AssertionError("accepted inconsistent LOAD row")

# Compare the unprofiled GET trials against the tables, including the
# initial log recorded before the latency client emitted a LOAD row.

for suffix, rates in [("initial", [4500]), ("repeat", [4500]), ("final", [4500, 1000])]:
    log = (root / f"docs/results/docker-get-{suffix}.txt").read_text()
    trials, clean = parse_get(log, rates, suffix == "initial", suffix == "initial")
    assert clean == log.splitlines()
    for pos in range(0, len(trials), 8):
        out = StringIO()
        with redirect_stdout(out):
            report_get(trials[pos:pos + 8])
        assert out.getvalue().strip() in (root / "docs/get.md").read_text()

for original, bad in [
    ("CASE src uniform", "CASE before uniform"),
    ("LOAD completed=36000", "LOAD completed=35999"),
    ("rejected_commands:0", "rejected_commands:1"),
    ("profile_get:0", "profile_get:1"),
    ("async_commits:9457", "async_commits:9456"),
    ("GET samples=30639", "GET samples=30638"),
    ("cache_page_hits:", "cache_page_hits:99999"),
    ("GET_SUM dispatch_ns=", "GET_SUM dispatch_ns=99999"),
    ("checkpoints:0\n", ""),
]:
    assert original in log
    try:
        parse_get(log.replace(original, bad, 1), rates)
    except ValueError:
        continue
    raise AssertionError(f"accepted inconsistent GET trial {original}")

log = (root / "docs/results/docker-arm-crc.txt").read_text()
trials, clean = parse_get(log, [4500])
assert clean == log.splitlines()
for (tree, _, _), row in trials:
    assert row["hardware_crc32c"] == (tree == "src")
out = StringIO()
with redirect_stdout(out):
    report_get(trials)
assert out.getvalue().strip() in (root / "docs/get.md").read_text()
for wrong in ("", "hardware_crc32c:0\n", "hardware_crc32c:2\n"):
    try:
        parse_get(log.replace("hardware_crc32c:1\n", wrong, 1), [4500])
    except ValueError:
        continue
    raise AssertionError("accepted inconsistent CPU feature flags")

# New clients report how much dispatch time the preceding request occupied.
# Both historical comparison formats should accept complete, consistent rows.
for filename, parser, options in [
    ("docker-reactor-stalls-repeat", parse, DATA), ("docker-arm-crc", parse_get, [4500])
]:
    annotated = []
    for line in (root / f"docs/results/{filename}.txt").read_text().splitlines():
        if line.startswith("GET_SUM "):
            total = line.split()[1].split("=")[1]
            annotated.append(f"DISPATCH after_get=0 after_set=0 blocked_ns=0 other_ns={total}")
        annotated.append(line)
    _, clean = parser("\n".join(annotated), options)
    assert clean == annotated
    del annotated[next(i for i, line in enumerate(annotated) if line.startswith("DISPATCH "))]
    try:
        parser("\n".join(annotated), options)
    except ValueError:
        continue
    raise AssertionError("accepted partial DISPATCH rows")

# Preserve the complete two-host run including the overloaded pass. Boot and
# setup output from either machine must stay out of the measurement export.
log = (root / "docs/results/gce-network.txt").read_text()
rows, clean = parse_network("boot messages\n" + log + "cleanup complete\n")
assert clean == log.splitlines()
assert sum(row["LOAD"]["completed"] for row in rows) == 504000
out = StringIO()
with redirect_stdout(out):
    report_network(rows)
assert out.getvalue().strip() in (root / "docs/network.md").read_text()
for original, bad in [
    ("M6_COMPLETE client", ""),
    ("M6 0 CASE direct uniform 0", "M6 0 CASE peer uniform 0"),
    ("M6 0 CASE direct uniform 0", "M6 0 CASE direct uniform 0\nM6 0 CASE direct uniform 0"),
    ("M6 0 LOAD", "missing"),
    ("clients=16", "clients=8"),
    ("completed=36000", "completed=35999"),
    ("after_set=", "after_set=99999"),
    ("blocked_ns=", "blocked_ns=99999"),
    ("keys=4097", "keys=4096"),
    ("async_commits=9458", "async_commits=9457"),
    ("get_samples=30639", "get_samples=30638"),
    ("hardware_crc32c=1", "hardware_crc32c=0"),
    ("rejected_commands=0", "rejected_commands=1"),
    ("hot_percent=90", "hot_percent=80"),
    ("rtt_only=", "rtt_only=99999"),
]:
    assert original in log
    try:
        parse_network(log.replace(original, bad, 1))
    except ValueError:
        continue
    raise AssertionError(f"accepted inconsistent network trial {original}")
