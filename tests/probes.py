# SPDX-License-Identifier: BUSL-1.1
"""Use the real binary to check timed read-only controls and invalid mixtures."""
import json
from contextlib import redirect_stdout
from copy import deepcopy
from io import StringIO
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from network import Client, serve

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "ci"))
from control_report import report
from stall_report import client_records


def command(*args, success=True):
    result = subprocess.run([sys.argv[2], *args], env=dict(os.environ, TOWER_PASSWORD="probe-password"),
                            capture_output=True, timeout=15, text=True)
    assert (result.returncode == 0) == success, result.stderr
    assert "probe-password" not in result.stdout + result.stderr
    return result.stdout


with tempfile.TemporaryDirectory() as name:
    with serve(name + "/probe", password="probe-password", reactor=True, cache_mib=1) as (port, _):
        options = ["--auth", str(port), "2", "100", "1"]
        c = Client(port)
        assert c("AUTH", "probe-password") == b"+OK"
        for flag in ("ping", "get"):
            extra = [] if flag == "ping" else ["8", "8192"]
            logs = command("--probe", flag, *options, *extra)
            assert f"{flag}_only=1" in logs and f"{flag.upper()} samples=100 " in logs
            assert "LOAD completed=100 " in logs and "SET samples=" not in logs
            assert c("DBSIZE") == (b":0" if flag == "ping" else b":8")
        info = c("INFO").splitlines()
        assert b"cache_page_hits:300" in info and b"cache_page_misses:0" in info
        assert b"commit_generations:9" in info
        for args in (["--trace-requests", "--probe", "ping", *options],
                     ["--probe", "ping", *options, "8"], ["--probe", "put", *options],
                     ["--probe", "get", *options, "8", "1", "4", "90"]):
            command(*args, success=False)
        trace = command("--trace-client", "--pause-us", "5000", *options, "8", "8192")
        rows, _ = client_records(trace, grouped=True)
        pauses = [line.split()[1:] for line in trace.splitlines() if line.startswith("PAUSE ")]
        assert len(pauses) == 1 and len(rows) == 100
        slot, us, start, end = map(int, pauses[0])
        assert slot == 50 and us == 5000 and rows[slot].lane == 1
        assert rows[slot].scheduled <= start <= end - 5000000 and end <= rows[slot].sent
        assert "bench:" not in trace and "xxxx" not in trace
        for bad in ("0", "x", "1000001", "25n", "-5"):
            command("--trace-client", "--pause-us", bad, *options, success=False)
        command("--pause-us", "5000", *options, success=False)
        command("--trace-client", "--pause-us", "1", "--auth", str(port),
                "4", "5", "1", success=False)
        c.close()

for origin in ("docker", "gce"):
    saved = root / f"docs/results/{origin}-controls.jsonl"
    if not saved.exists():
        continue
    rows = [json.loads(line) for line in saved.read_text().splitlines()]
    result = StringIO()
    with redirect_stdout(result):
        report(rows)
    assert result.getvalue().strip() in (root / "docs/network.md").read_text()
    for i, field in [(1, "cache_page_hits"), (2, "pages_read"), (0, "pages_written"),
                     (0, "keys"), (3, "commit_generations"), (4, "cache_page_misses")]:
        wrong = deepcopy(rows)
        wrong[i][field] += 1
        try:
            with redirect_stdout(StringIO()):
                report(wrong)
        except ValueError:
            continue
        raise AssertionError(f"accepted invalid {field}")
