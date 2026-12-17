# SPDX-License-Identifier: BUSL-1.1
"""Compare driver coverage with the storage sizing model and archived 100B scan."""
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
from pathlib import Path
import subprocess
import sys

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "ci"))
from expiry_memory import parse, read, report, verify


def reject(rows, scan):
    try:
        with redirect_stdout(StringIO()):
            report(rows, scan)
    except ValueError:
        return
    raise AssertionError("invalid expiry evidence accepted")


for keys, owners in ((1, 1), (8192, 4), (13108, 64), (1000001, 3)):
    text = subprocess.check_output([sys.argv[1], str(keys), str(owners)], text=True)
    verify(read(text.splitlines()), keys, owners, linux=False)
for args in ([], ["-1", "1"], ["1", "0"], ["1", "65"], ["100000000001", "1"],
             ["100000000000", "2"], ["1x", "1"]):
    assert subprocess.run([sys.argv[1], *args], capture_output=True).returncode == 2

root = repo / "docs/results"
scan = parse((root / "routes-100b.json").read_text())
rows = read((root / "expiry-100b.txt").read_text().splitlines())
with redirect_stdout(StringIO()) as table:
    report(rows, scan)
assert table.getvalue().strip() in (repo / "docs/expiry.md").read_text()
reject(rows[1:], scan)
reject(rows[::-1], scan)
bad = deepcopy(rows)
bad[1]["swap_kib"] = -1
reject(bad, scan)
for field in ("owners", "limit", "regions", "bytes", "sparse", "dense", "swap_kib"):
    bad = deepcopy(rows)
    bad[-1][field] += 1
    reject(bad, scan)
for field in ("rss_kib", "anon_kib"):
    bad = deepcopy(rows)
    bad[1][field] = 1
    reject(bad, scan)
