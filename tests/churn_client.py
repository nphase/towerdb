# SPDX-License-Identifier: BUSL-1.1
"""Exercise the polling client and verify its ledger on a file-backed server."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from network import Client, serve
from reactor_group import shard

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from cycle_ledger import expires, key, replay, requests, value
from fill_report import read
from stall_report import client_records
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

# The relative arrival log does not require the server-side trace command.
for flags in (["--windows-local"], ["--windows-stream"], ["--windows", "--poll-workers", "2", "--announce-start"]):
    args = flags if "--poll-workers" in flags else [*flags, "--poll-workers", "2"]
    assert subprocess.run([latency, "--trace-arrivals", "--churn-ms", "100", *args,
                           "1", "20", "400", "1", "40"], timeout=5).returncode == 2
with tempfile.TemporaryDirectory() as d:
    with serve(str(Path(d)/"data"), mode="periodic", flush_ms=10) as (port, _):
        log = subprocess.check_output([latency, "--trace-arrivals", "--churn-ms", "100", "--windows",
                                      "--poll-workers", "2", str(port), "20", "400", "1", "40"],
                                      text=True, timeout=12)
    assert "SCHEDULE_NS" not in log and "LOOPBACK_START" not in log
    rows = [line.split() for line in log.splitlines() if line.startswith("CLIENT ")]
    assert len(rows) == 400
    for j, (tag, lane, seq, kind, due, sent, end) in enumerate(rows):
        assert (int(lane), int(seq), int(due)) == (j%20+1, j//20, j*2500000)
        assert kind in ("GET", "SET") and int(due) <= int(sent) < int(end)

# A client-only trace must work with a normal server. Both origin markers
# must refer to the same schedule as the companion MGET connection.
with tempfile.TemporaryDirectory() as d:
    with serve(str(Path(d)/"data"), mode="periodic", flush_ms=10) as (port, _):
        result = subprocess.run([latency, "--trace-client", "--churn-ms", "100", "--windows",
                                 "--poll-workers", "2", "--announce-start", str(port),
                                 "20", "400", "1", "40"], text=True, capture_output=True, timeout=12, check=True)
    lines = result.stdout.splitlines()
    tag, origin = lines[1].split()
    assert tag == "SCHEDULE_NS" and int(origin) > 0 and lines[2] == "LOOPBACK_START " + origin
    records, stats = client_records(result.stdout, capacity=True)
    assert len(records) == 400 and stats["GET"]["samples"] == 340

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

# The untimed conditional preload must never overwrite an occupied test
# server. An unexpected shard count, relaxed acknowledgments or any failed
# group aborts before scheduled arrivals.
def grouped(port, owners, mode="--preload-msetnx"):
    return subprocess.run([latency, "--churn-ms", "100", mode, str(owners),
                           "--windows-stream", "--poll-workers", "2",
                           str(port), "20", "400", "1", "400"],
                          capture_output=True, timeout=16)


with tempfile.TemporaryDirectory() as d:
    path = Path(d) / "cycle-grouped"
    path.mkdir()
    (path/"result").write_text('{"case":"cycle-grouped"}')
    for invalid in (0, 65):
        assert grouped(1, invalid).returncode == 2
    for name, mode, shards, limit in (("relaxed", "periodic", 2, 1024),
                                      ("wrong", "durable", 1, 1024),
                                      ("small", "durable", 2, 8)):
        with serve(str(path/name), mode=mode, shards=shards, keys=limit) as (port, _):
            failed = grouped(port, 2)
            assert failed.returncode == 1 and b"PRELOAD " not in failed.stdout and b"WINDOW " not in failed.stdout
            check = Client(port)
            if name != "small":
                assert check("DBSIZE") == b":0"
            check.close()
    with serve(str(path/"occupied"), shards=2) as (port, _):
        client = Client(port)
        assert client("SET", key(0), b"prior") == b"+OK"
        failed = grouped(port, 2)
        assert failed.returncode == 1 and b"PRELOAD " not in failed.stdout and b"WINDOW " not in failed.stdout
        assert client("GET", key(0)) == b"prior" and client("DBSIZE") == b":1"
        client.close()
    reactors = not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) >= 2
    with serve(str(path/"data"), reactor=reactors, shards=2, ring=True) as (port, proc):
        result = grouped(port, 2)
        assert result.returncode == 0, result.stderr
        source = path/"client"
        source.write_bytes(result.stdout)
        proc.kill()
        proc.wait(10)
    row = read(path)
    _, versions, digest = replay(row)
    assert row["plan"]["preload_owners"] == 2
    assert row["GET"]["samples"] == 340 and row["SET"]["samples"] == 60
    assert row["VERSIONS"] == {f"k{i}": v for i, v in enumerate(versions)}
    assert verify(source)["digest"] == digest
    timing = verify(source, deadlines=True)["deadlines"]
    assert timing["gets"] == 340 and timing["allowed_late"] == 3
    assert timing["meets_get_p99"] == (row["windows"][0]["late"] <= 3)
    assert timing["set_p99_ns"] == row["SET"]["p99_ns"]
    assert timing["drain_ns"] == row["LOAD"]["drain_ns"]
    expected = [[0, 0] for _ in range(8)]
    for i in range(400):
        expected[i % 8][shard(key(i))] += 1
    assert row["PRELOAD"]["groups"] == sum((n + 6)//7 for worker in expected for n in worker)
    with serve(str(path/"data"), reactor=reactors, shards=2, ring=True) as (port, _):
        client = Reopened(port)
        assert verify(source, client)["checked"] == 400
        client.close()
    source.write_bytes(result.stdout.replace(b"PRELOAD groups=", b"PRELOAD groups=99999"))
    try:
        verify(source)
    except ValueError:
        pass
    else:
        raise AssertionError("impossible preload group count accepted")

    # Preparing an image never enters the timed phase. Verification
    # requires every version-zero value and the absence of all deadlines.
    with serve(str(path/"matched"), reactor=reactors, shards=2, ring=True) as (port, _):
        result = grouped(port, 2, "--prepare-msetnx")
        assert result.returncode == 0 and len(result.stdout.splitlines()) == 2, result.stderr
        assert b"prepare_only=1" in result.stdout and b"PRELOAD " in result.stdout
        client = Client(port)
        assert client("DBSIZE") == b":400"
        assert client("GET", key(399)) == value(399, 0)
        client.close()
    with serve(str(path/"matched"), reactor=reactors, shards=2, ring=True) as (port, _):
        client = Client(port)
        for k, v, tail in [(399, value(399, 1), ()), (0, value(0, 0), ("PX", 60000))]:
            assert client("SET", key(k), v, *tail) == b"+OK"
            failed = grouped(port, 2, "--verify-mget")
            assert failed.returncode == 1 and b"PRELOAD " not in failed.stdout
            assert client("GET", key(k)) == v
            assert client("SET", key(k), value(k, 0)) == b"+OK"
        result = grouped(port, 2, "--verify-mget")
        assert result.returncode == 0, result.stderr
        assert b"verify_preload=1" in result.stdout
        source.write_bytes(result.stdout)
        assert verify(source)["digest"] == digest
        client.close()
