# SPDX-License-Identifier: BUSL-1.1
"""Hold back a lane past two deadlines and inspect live output before drain."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Event

from network import reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from cycle_ledger import key, key_id, replay, stream, value
from dispatch_report import windows
from fill_report import check_replies, read

binary = sys.argv[1]
options = ["--churn-ms", "0", "--windows-stream", "--poll-workers", "2"]
for bad in (["--windows-stream"], ["--mixed-records", "--windows-stream", "--poll-workers", "2"],
            ["--trace-requests", *options], ["--trace-capacity", *options]):
    assert subprocess.run([binary, *bad, "1", "20", "120", "3", "40"], timeout=5).returncode == 2

refusals = {0, 7, 134, 248}
third_second, printed = Event(), Event()
versions = [0] * 40


def lane(i, sock):
    with sock, sock.makefile("rb") as f:
        sock.settimeout(8)
        for j in range(i, 360, 20):
            request = reply(f)
            k = key_id(j, 40)
            assert k % 20 == i
            if j == 0:
                assert third_second.wait(4)
            if j == 241:
                third_second.set()
            if j == 340:
                # The last window cannot finish until stdout has flushed.
                assert printed.wait(4)
            if (j % 20 + j // 20) % 20 in (0, 7, 14):
                assert request == [b"SET", key(k), value(k, j + 1)]
                if j in refusals:
                    sock.sendall(b"-OOM storage capacity reached\r\n")
                else:
                    versions[k] = j + 1
                    sock.sendall(b"+OK\r\n")
            else:
                assert request == [b"GET", key(k)]
                body = value(k, versions[k])
                sock.sendall(b"$%d\r\n" % len(body) + body + b"\r\n")


def start(stack, seconds, rate):
    server = stack.enter_context(socket.create_server(("127.0.0.1", 0), backlog=24))
    server.settimeout(8)
    cmd = [binary, *options, str(server.getsockname()[1]), "20", str(rate), str(seconds), "40"]
    proc = stack.enter_context(subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
    with server.accept()[0] as preload, preload.makefile("rb") as f:
        preload.settimeout(8)
        for k in range(40):
            assert reply(f) == [b"SET", key(k), value(k, 0)]
            preload.sendall(b"+OK\r\n")
    return proc, [stack.enter_context(server.accept()[0]) for _ in range(20)]


with ExitStack() as stack:
    p, clients = start(stack, 3, 120)
    with ThreadPoolExecutor(20) as pool:
        tasks = [pool.submit(lane, i, conn) for i, conn in enumerate(clients)]
        lines = []
        for line in p.stdout:
            lines.append(line)
            if line.startswith("WINDOW second=1 "):
                assert p.poll() is None
                printed.set()
        for task in tasks:
            task.result(timeout=10)
        assert p.wait(5) == 3, p.stderr.read()

with tempfile.TemporaryDirectory() as d:
    path = Path(d) / "cycle-stream"
    path.mkdir()
    (path / "result").write_text('{"case":"cycle-stream","status":3}')
    raw = "".join(lines)
    (path / "client").write_text(raw)
    row = read(path)
    assert row["windows"][0]["backlog"] >= 6 and row["windows"][1]["backlog"] >= 12
    assert row["GET_LATE"]["blocked"] and row["STREAM"]["peak_per_lane"] >= 12
    assert row["REFUSED_SLOTS"] == {f"s{i}": 1 for i in refusals}
    assert [w["refused"] for w in row["windows"]] == [2, 1, 1]
    check_replies(row, {}, 306, 306, 360)
    windows(row)
    assert replay(row)[1] == versions and stream.cache_info().currsize == 0
    assert row["VERSIONS"] == {f"k{k}": v for k, v in enumerate(versions)}
    for bad in (raw.split("STREAM ")[0], raw.replace("REFUSED_SLOT slot=0", "REFUSED_SLOT slot=7"),
                raw + "REFUSED_SLOT slot=14\n", raw.replace("REFUSED_SLOTS\n", "REFUSED_SLOTS s1=1\n")):
        (path / "client").write_text(bad)
        try:
            read(path)
        except ValueError:
            continue
        raise AssertionError("invalid or incomplete ledger accepted")

# Start a seven-day schedule, inject a wrong GET on the second connection.
# The consumer must wake and fail without a completed ledger or full history.
with ExitStack() as stack:
    p, clients = start(stack, 604800, 16000)
    clients[1].settimeout(5)
    with clients[1].makefile("rb") as f:
        assert reply(f)[0] == b"GET"
    clients[1].sendall(b"$3\r\nbad\r\n")
    output, error = p.communicate(timeout=6)
    assert p.returncode == 1 and "lane=2 seq=0 GET" in error and "unexpected reply bytes" in error
    assert "seconds=604800" in output and "STREAM " not in output and "VERSIONS" not in output
