# SPDX-License-Identifier: BUSL-1.1
"""Reject incomplete, overlapping-key or non-concurrent index capacity evidence."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import re
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from resident_report import report

a, b = [(root / f"docs/results/resident-100b-{i}.txt").read_text() for i in range(2)]
result = report(a, b)
assert ["\n".join(lines) + "\n" for lines in result] == [a, b]
late = re.sub(r"epoch_ms=(\d+)", lambda m: f"epoch_ms={int(m[1]) + 86400000}", b)
for left, right in [
    (a, a), (b, a), (a, late), (a, b.replace("release", "verified")),
    (a.replace("swap_kib=0", "swap_kib=1"), b), (a, re.sub(r"anon_kib=\d+", "anon_kib=1", b)),
    (a.replace("bytes=750000000000", "bytes=749999999999", 1), b),
    (a.replace("checked=50000000000", "checked=49999999999", 1), b),
    (a, b.replace("misses=50000", "misses=49999", 1)), (a, re.sub(r"checksum=\d+", "checksum=0", b)),
    (a, b.replace("RESIDENT_EXIT_0", "")), (a + "RESIDENT_EXIT_1\n", b),
]:
    try:
        with redirect_stdout(StringIO()):
            report(left, right)
    except ValueError:
        continue
    raise AssertionError("accepted invalid index evidence")
