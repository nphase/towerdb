"""Reproduce the published cache trial and reject inconsistent measurements."""
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from reactor_report import parse, SKEW


def verify(path):
    log = path.read_text()
    rows, clean = parse(log, SKEW)
    assert "\n".join(clean) + "\n" == log
    assert sum(row[op]["samples"] for row in rows.values() for op in ("GET", "SET")) == 264000
    for original, incorrect in (
        ("GET_HOT samples=6197", "GET_HOT samples=6198"),
        ("GET_COLD_SUM dispatch_ns=", "GET_COLD_SUM dispatch_ns=999"),
        ("commit_generations:5267", "commit_generations:5266"),
        ("async_gets:6830", "async_gets:6829"),
        ("cache_mib:4", "cache_mib:0"),
        ("hot_percent=90", "hot_percent=91"),
        (" p50_ns=", " p50_ns=999999999"),
        ("CASE cache64 2", "CASE cache4 2"),
    ):
        assert original in log
        try:
            parse(log.replace(original, incorrect, 1), SKEW)
        except ValueError:
            continue
        raise AssertionError(f"accepted inconsistent {original}")


verify(root / "docs/results/docker-reactor-skew.txt")
verify(root / "docs/results/gce-reactor-skew.txt")
