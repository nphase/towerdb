# SPDX-License-Identifier: BUSL-1.1
"""Verify the deterministic split, request mix and both per-group timing totals."""
from contextlib import closing
from pathlib import Path
from network import Client, reply, serve
import json
import os
import socket
import time
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from cache_schedule import history, payload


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
    delay = rows.pop("DISPATCH")
    assert delay["after_get"] + delay["after_set"] <= rows["GET"]["samples"]
    assert delay["blocked_ns"] + delay["other_ns"] == rows["GET_SUM"]["dispatch_ns"]
    load = rows.pop("LOAD")
    assert load["completed"] == 500
    assert 0 <= load["in_window"] <= load["completed"]
    assert load["drain_ns"] >= 0
    assert (load["in_window"] == load["completed"]) == (load["drain_ns"] == 0)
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


def versioned(path, hot):
    args = [sys.argv[2], "--versioned-capacity", "--windows", "--poll-workers", "2"]
    if hot:
        args.insert(1, "--trace-arrivals")
    with serve(path, reactor=True, ring=True, cache_mib=1, ring_cache=True) as (port, proc):
        cmd = args+[str(port), "4", "600", "1"]
        for bad in (["33", "8192"], ["32", "8192", "5", "90"], ["4194308", "8192"]):
            assert subprocess.run(cmd+bad, capture_output=True, timeout=5).returncode == 2
        cmd += ["32", "8192"]
        if hot:
            cmd += ["8", "90"]
        output = subprocess.check_output(cmd, timeout=15, text=True)
        arrivals = [line.split() for line in output.splitlines() if line.startswith("CLIENT ")]
        assert len(arrivals) == (600 if hot else 0)
        last = [0]*4
        for j, (_, lane, seq, op, due, sent, end) in enumerate(arrivals):
            assert (int(lane), int(seq)) == (j%4+1, j//4) and op in ("GET", "SET")
            assert int(due) == j*10**9//600 and max(int(due), last[j%4]) <= int(sent) <= int(end)
            last[j%4] = int(end)
        rows = {a: dict(pair.split("=") for pair in rest) for a, *rest in
                (line.split() for line in output.splitlines()[1:]) if a in ("HISTORY", "GET", "SET", "GET_HOT")}
        latest, reads, writes, hits, updated = history(32, 4, 600, 8 if hot else 0, 90 if hot else 0)
        assert int(rows["GET"]["samples"]) == sum(reads.values())
        assert int(rows["SET"]["samples"]) == sum(writes.values())
        assert updated > 0 and rows["HISTORY"] == dict(updated_gets=str(updated), changed_keys=str(len(writes)))
        assert (int(rows["GET_HOT"]["samples"]) == hits) if hot else "GET_HOT" not in rows
        proc.kill()
        proc.wait(10)
    with serve(path, reactor=True, ring=True) as (port, _), closing(Client(port)) as client:
        for i, version in enumerate(latest):
            assert client("GET", i.to_bytes(8, "little")+bytes(range(248))) == payload(i, version)


with tempfile.TemporaryDirectory() as d:
    versioned(d+"/striped", False)
    versioned(d+"/hot", True)
    with serve(d + "/store", mode="buffered", cache_mib=1, reactor=True) as (port, _):
        run(port)
        run(port, "4", "90")
        for args in (("4",), ("0", "90"), ("32", "90"), ("1", "0"), ("1", "100")):
            run(port, *args)


# A held reply on one socket crosses two arrivals. Confirm the watch
# attributes them to that exchange even when the lane count is not 20.
if sys.platform == "linux" and len(os.sched_getaffinity(0)) >= 2:
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(10)
        port = str(listener.getsockname()[1])
        args = [sys.argv[2], "--trace-arrivals", "--versioned-capacity", "--windows",
                "--poll-workers", "1", "--watch-cpu", str(max(os.sched_getaffinity(0)))]
        params = [port, "1", "20", "1", "1", "8192"]
        assert subprocess.run(args+["--report-cpu", "0"]+params, timeout=5).returncode == 2
        with subprocess.Popen(args+params, stdout=subprocess.PIPE, text=True) as client:
            with listener.accept()[0] as preload, preload.makefile("rb") as stream:
                verb, key, data = reply(stream)
                assert verb == b"SET" and data == payload(0, 0)
                preload.sendall(b"+OK\r\n")
                with listener.accept()[0] as worker, worker.makefile("rb") as requests:
                    for i in range(20):
                        command = reply(requests)
                        if i == 0:
                            time.sleep(.14)
                        assert command[1] == key
                        if command[0] == b"GET":
                            worker.sendall(b"$8192\r\n"+data+b"\r\n")
                        else:
                            assert command == [b"SET", key, payload(0, i+1)]
                            data = command[2]
                            worker.sendall(b"+OK\r\n")
            stdout, _ = client.communicate(timeout=10)
            assert client.returncode == 0, stdout
        lines = stdout.splitlines()
        watch = json.loads(next(line[6:] for line in lines if line.startswith("WATCH ")))
        slots = [list(map(int, line.split()[-3:])) for line in lines if line.startswith("CLIENT ")]
        head = watch["exchanges"][0]
        assert head[:4] == [0, *slots[0]] and head[3]-head[2] >= 130_000_000
        assert head[4] >= 1 and slots[1][1] >= head[3] > slots[2][0]


# Delay the only timed reply until after the one-second schedule. Verify
# that a successful but late operation is counted and contributes drain time.
with socket.create_server(("127.0.0.1", 0)) as listener:
    listener.settimeout(10)
    port = str(listener.getsockname()[1])
    with subprocess.Popen([sys.argv[2], port, "1", "1", "1", "1", "0"],
                          stdout=subprocess.PIPE, text=True) as client:
        with listener.accept()[0] as preload, preload.makefile("rb") as stream:
            assert reply(stream) == [b"SET", b"bench:0", b""]
            preload.sendall(b"+OK\r\n")
            with listener.accept()[0] as worker, worker.makefile("rb") as requests:
                command = reply(requests)
                assert command in ([b"GET", b"bench:0"], [b"SET", b"bench:0", b""])
                time.sleep(1.1)
                worker.sendall(b"$0\r\n\r\n" if command[0] == b"GET" else b"+OK\r\n")
        stdout, _ = client.communicate(timeout=10)
        assert client.returncode == 0, stdout
        row = next(line for line in stdout.splitlines() if line.startswith("LOAD "))
        assert row.startswith("LOAD completed=1 in_window=0 drain_ns="), row
        assert int(row.split("drain_ns=")[1]) >= 100_000_000, row


# Back up one connection. Later GETs must account for the occupied socket.
with socket.create_server(("127.0.0.1", 0)) as listener:
    listener.settimeout(10)
    port = str(listener.getsockname()[1])
    with subprocess.Popen([sys.argv[2], port, "1", "20", "1", "1", "0"],
                          stdout=subprocess.PIPE, text=True) as client:
        with listener.accept()[0] as preload, preload.makefile("rb") as stream:
            assert reply(stream) == [b"SET", b"bench:0", b""]
            preload.sendall(b"+OK\r\n")
            with listener.accept()[0] as worker, worker.makefile("rb") as requests:
                for i in range(20):
                    command = reply(requests)
                    if i == 0:
                        time.sleep(.5)
                    worker.sendall(b"$0\r\n\r\n" if command[0] == b"GET" else b"+OK\r\n")
        stdout, _ = client.communicate(timeout=10)
        assert client.returncode == 0, stdout
        row = next(line for line in stdout.splitlines() if line.startswith("DISPATCH "))
        delay = dict(field.split("=") for field in row.split()[1:])
        assert int(delay["blocked_ns"]) > 500_000_000, delay
        assert int(delay["after_get"]) > 0 and int(delay["after_set"]) > 0, delay
