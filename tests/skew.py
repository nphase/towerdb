# SPDX-License-Identifier: BUSL-1.1
"""Verify the deterministic split, request mix and both per-group timing totals."""
from network import serve
import subprocess
import sys
import tempfile


def run(port, *split):
    result = subprocess.run([sys.argv[2], str(port), "2", "500", "1", "32", "8192", *split],
                            capture_output=True, text=True, timeout=15)
    if split and split != ("4", "90"):
        assert result.returncode == 2, result
        return
    assert result.returncode == 0, result
    rows = {}
    for line in result.stdout.splitlines()[1:]:
        name, *fields = line.split()
        rows[name] = {k: int(v) for k, v in (f.split("=") for f in fields)}
    assert rows["GET"]["samples"] == 429 and rows["SET"]["samples"] == 71
    if not split:
        assert set(rows) == {"GET", "SET", "GET_SUM", "SET_SUM"}
        return
    assert rows["GET_HOT"]["samples"] == 388 and rows["GET_COLD"]["samples"] == 41
    late = rows["GET_LATE"]
    count = sum(late[k] for k in ("dispatch_only", "rtt_only", "both", "combined"))
    assert count <= rows["GET"]["samples"]
    late_ns = late["dispatch_ns"] + late["rtt_ns"]
    assert late_ns >= count * 250000
    assert 0 <= rows["GET_SUM"]["elapsed_ns"] - late_ns <= (429 - count) * 249999
    for field, value in rows["GET_SUM"].items():
        assert value == rows["GET_HOT_SUM"][field] + rows["GET_COLD_SUM"][field]


with tempfile.TemporaryDirectory() as d:
    with serve(d + "/store", mode="buffered", cache_mib=1, reactor=True) as (port, _):
        run(port)
        run(port, "4", "90")
        for args in (("4",), ("0", "90"), ("32", "90"), ("1", "0"), ("1", "100")):
            run(port, *args)
