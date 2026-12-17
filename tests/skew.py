# SPDX-License-Identifier: BUSL-1.1
"""Verify the deterministic split, request mix and both per-group timing totals."""
from network import reply, serve
import socket
import time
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


with tempfile.TemporaryDirectory() as d:
    with serve(d + "/store", mode="buffered", cache_mib=1, reactor=True) as (port, _):
        run(port)
        run(port, "4", "90")
        for args in (("4",), ("0", "90"), ("32", "90"), ("1", "0"), ("1", "100")):
            run(port, *args)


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
