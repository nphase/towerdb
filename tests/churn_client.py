# SPDX-License-Identifier: BUSL-1.1
"""Exercise the polling client and verify its ledger on a file-backed server."""
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from network import Client, serve

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from cycle_ledger import expires, key, replay, requests, value
from fill_report import read
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from stream_check import latest, verify


class Reopened(Client):
    def info(self):
        return dict(line.split(":", 1) for line in self("INFO").decode().splitlines() if ":" in line)

    def get(self, k):
        return self("GET", k)


# Exercise a seven-day schedule crossing the 32-bit slot boundary.
end = 604800 * 16000
assert min(latest(40, end)) > 2**32
for count in (20, 40, 100):
    expected = [0] * count
    for j, (i, write) in enumerate(requests(count, 1000)):
        if write:
            expected[i] = j + 1
        if j % 20 == 19:
            assert list(latest(count, j + 1)) == expected


latency = sys.argv[2]
for ttl, mode, workers, count in (("-1", "--windows-local", 2, 40),
                                  ("60001", "--windows-local", 2, 40),
                                  ("1", "--windows", 0, 40),
                                  ("1", "--windows-gaps", 0, 40),
                                  ("1", "--windows-stream", 0, 40),
                                  ("1", "--windows-local", 0, 40),
                                  ("1", "--windows-local", 2, 41),
                                  ("1", "--windows-local", 2, 4194320)):
    cmd = [latency, "--churn-ms", ttl, mode]
    if workers:
        cmd.extend(["--poll-workers", str(workers)])
    assert subprocess.run([*cmd, "1", "20", "400", "1", str(count)], timeout=5).returncode == 2

for ttl, window in ((0, "--windows-local"), (100, "--windows-local"), (100, "--windows"), (100, "--windows-gaps"),
                    (100, "--windows-stream")):
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / f"cycle-{ttl}"
        path.mkdir()
        (path/"result").write_text('{"case":"' + path.name + '"}')
        with serve(str(path/"data"), mode="periodic", flush_ms=10) as (port, _):
            with (path/"client").open("x") as out:
                subprocess.run([latency, "--churn-ms", str(ttl), window, "--poll-workers",
                                "2", str(port), "20", "400", "1", "40"], stdout=out, check=True, timeout=12)
        row = read(path)
        _, versions, digest = replay(row)
        assert ("STREAM" in row) == (window == "--windows-stream")
        if window == "--windows-stream":
            assert 0 < row["STREAM"]["peak_per_lane"] <= row["plan"]["stream_slots"] == 16384
        assert ("start_ns" in row) == (window == "--windows-local")
        if window != "--windows-local":
            late = row["GET_LATE"]
            assert sum(late[k] for k in ("both", "combined", "rtt_only", "dispatch_only")) == row["windows"][0]["late"]
            assert late["blocked_ns"] <= min(late["dispatch_ns"], row["DISPATCH"]["blocked_ns"])
            w = row["windows"][0]
            assert ("slow_rtt" in w) == ("poll_gaps" in row["plan"]) == (window == "--windows-gaps")
            if window == "--windows-gaps":
                assert w["slow_rtt"] == late["rtt_only"] + late["both"]
                assert w["head_set"] + w["head_get"] == late["blocked"]
                assert 0 < w["max_rtt_gap_ns"] <= w["max_rtt_ns"] <= w["max_ns"]
        assert row["VERSIONS"] == {f"k{i}": v for i, v in enumerate(versions)}
        assert row["CHURN"]["updated_reads"] > 0
        assert row["CHURN"]["ttl_writes"] == (6 if ttl else 0)
        assert row["GET_HIT"]["samples"] + row["GET_MISS"]["samples"] == 340
        if not ttl:
            assert row["GET_MISS"]["samples"] == 0
        time.sleep(ttl / 1000 + .01)
        with serve(str(path/"data")) as (port, _):
            client = Reopened(port)
            for i, v in enumerate(versions):
                assert client("GET", key(i)) == (None if ttl and expires(v) else value(i, v))
            if window == "--windows-stream":
                source = path / "client"
                result = verify(source, client)
                assert result["digest"] == digest and result["checked"] == 40
                assert client("SET", key(2), b"corrupt") == b"+OK"
                try:
                    verify(source, client)
                except ValueError as exc:
                    assert "recovery mismatch key=2" in str(exc)
                else:
                    raise AssertionError("altered record accepted")
                text = source.read_text()
                for bad in (text.replace("WINDOW second=1", "WINDOW second=2"),
                            text.replace(f"k0={versions[0]}", "k0=99999"),
                            text.replace("stream_slots=16384", "stream_slots=99999"),
                            text.replace("REFUSED_SLOTS\n", "REFUSED_SLOT slot=0\nREFUSED_SLOTS\n"),
                            text[:-1], text[:text.index("GET_8192_SUM")]):
                    assert bad != text
                    source.write_text(bad)
                    try:
                        verify(source)
                    except (ValueError, KeyError):
                        continue
                    raise AssertionError("corrupt streaming log accepted")
            client.close()
