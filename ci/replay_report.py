# SPDX-License-Identifier: BUSL-1.1
"""Check an ordered pair of restart comparisons on four file-backed SPDK targets."""
import json
from pathlib import Path
import re
import sys

from durable_report import check
import resume_report

ORDER = ("Original", "Read ahead", "Read ahead", "Original")


def delta(stage):
    before, after = stage["before_open_media"], stage["open_media"]
    result = {}
    for key in ("bytes_written", "bytes_read", "num_read_ops"):
        for sample in before, after:
            check(len(sample[key]) == 4 and all(type(n) is int and n >= 0 for n in sample[key]),
                  "invalid media counters")
        result[key] = [a - b for a, b in zip(after[key], before[key])]
    check(before["bytes_written"] == [0] * 4, "target wrote before open")
    return result


def validate(rows):
    check(len(rows) == len(ORDER), "expected four opens")
    check(len(set(r["run_id"] for r in rows)) == len(rows) and
          all(re.fullmatch("[a-f0-9]{32}", r["run_id"]) for r in rows), "duplicate or invalid run")
    binaries = {}
    common = ("first", "count", "step", "counts", "pages_per_owner", "keys_per_owner",
              "id_sum", "hash_sum", "socket_timeout", "population_sha256")
    for mode, row in zip(ORDER, rows):
        resume_report.validate(row)
        check(all(re.fullmatch("[a-f0-9]{64}", row[k]) for k in ("population_sha256", "binary_sha256")),
              "invalid identity")
        check(all(row[k] == rows[0][k] for k in common), "population or setup changed")
        check(binaries.setdefault(mode, row["binary_sha256"]) == row["binary_sha256"], "binary changed")
        check(row.get("starting", {}).get("done") == row["count"] and len(row["stages"]) == 1,
              "verification of complete images only")
        stage = row["stages"][0]
        check(stage["action"] == "verify" and stage["snapshot"] == row["starting"]["snapshot"],
              "expected unchanged verified state")
        # Each owner reads two descriptors at preflight and again at open.
        # These fixed ID ranges have no extra full-key collision reads.
        media = delta(stage)
        counts = row["counts"]
        pages = [3 * n + 4 for n in counts]
        commands = [4 + (2 * n if mode == "Original" else (3 * n + 31) // 32) for n in counts]
        check(media["bytes_written"] == [0] * 4 and media["bytes_read"] == [4096 * p for p in pages]
              and media["num_read_ops"] == commands, "unexpected startup I/O")
    check(len(set(binaries.values())) == 2, "same binary for both paths")


def report(rows):
    validate(rows)
    print("| Scan | Open s | Read commands | Bytes read | Verify s | Bytes written |")
    print("|---|---:|---:|---:|---:|---:|")
    for mode, row in zip(ORDER, rows):
        stage = row["stages"][0]
        media = delta(stage)
        print(f'| {mode} | {stage["open_ns"]/1e9:.3f} | {sum(media["num_read_ops"]):,} | '
              f'{sum(media["bytes_read"]):,} | {stage["report"]["elapsed_ns"]/1e9:.3f} | '
              f'{sum(stage["controller_bytes"]):,} |')


if __name__ == "__main__":
    path = (Path(sys.argv[1]) if len(sys.argv) > 1 else
            Path(__file__).resolve().parents[1] / "docs/results/docker-replay-small.jsonl")
    report([json.loads(line) for line in path.read_text().splitlines()])
