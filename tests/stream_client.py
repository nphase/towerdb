# SPDX-License-Identifier: BUSL-1.1
"""Hold back a lane past two deadlines and inspect live output before drain."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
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
from queue_origins import inspect_client as origins

binary = sys.argv[1]
options = ["--churn-ms", "0", "--windows-stream", "--poll-workers", "2"]
for bad in (["--windows-stream"], ["--mixed-records", "--windows-stream", "--poll-workers", "2"],
            ["--trace-requests", *options], ["--trace-capacity", *options]):
    assert subprocess.run([binary, *bad, "1", "20", "120", "3", "40"], timeout=5).returncode == 2

for args in (["--live-range", "0"], ["--live-range", "-1", "--verify-mget", "4"],
             ["--live-range", "0", "--verify-mget", "4"]):
    # Live updates require verified preload, valid bounds and mutual TLS.
    cmd = [binary, "--churn-ms", "0", *args, "--windows-stream", "--poll-workers", "2"]
    assert subprocess.run([*cmd, "1", "20", "120", "3", "40"], timeout=5).returncode == 2
assert subprocess.run([binary, *options, "1", "20", "120", "3", "100000000000"], timeout=5).returncode == 2

# Timing is only available to a local live stream with a bounded sealed recording.
for fd in ("-1", "2", "3x", "999999"):
    cmd = [binary, "--churn-ms", "0", "--live-range", "0", "--live-timing-fd", fd,
           "--verify-mget", "4", *options[2:], "--tls", "127.0.0.1", "ca", "cert", "key",
           "1", "20", "120", "3", "40"]
    assert subprocess.run(cmd, timeout=5).returncode == 2
    split = [binary, "--churn-ms", "0", "--live-range", "0", "--live-timing-fd", fd, "--live-stages",
             "--verify-mget", "4", "--windows-stream", "--owner-window", "16", "--poll-workers", "2",
             "--tls", "127.0.0.1", "ca", "cert", "key", "1", "500", "120", "3", "500"]
    assert subprocess.run(split, timeout=5).returncode == 2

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


def start(stack, seconds, rate, sockets=20, keys=40, ttl=0, capture=None):
    server = stack.enter_context(socket.create_server(("127.0.0.1", 0), backlog=64))
    server.settimeout(8)
    cmd = [binary, "--churn-ms", str(ttl), *options[2:], str(server.getsockname()[1]),
           str(sockets), str(rate), str(seconds), str(keys)]
    if capture:
        i = cmd.index("--poll-workers")
        cmd[i:i] = ["--queue-origins", capture]
    proc = stack.enter_context(subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
    with server.accept()[0] as preload, preload.makefile("rb") as f:
        preload.settimeout(8)
        for k in range(keys):
            assert reply(f) == [b"SET", key(k), value(k, 0)]
            preload.sendall(b"+OK\r\n")
    return proc, [stack.enter_context(server.accept()[0]) for _ in range(sockets)]


with ExitStack() as stack:
    capture = Path(stack.enter_context(tempfile.TemporaryDirectory()))/"origins.jsonl"
    p, clients = start(stack, 3, 120, capture=capture)
    with ThreadPoolExecutor(20) as pool:
        tasks = [pool.submit(lane, i, conn) for i, conn in enumerate(clients)]
        lines = []
        for line in p.stdout:
            lines.append(line)
            if line.startswith("WINDOW second=1 "):
                assert p.poll() is None
                # Streaming flushes the side file before publishing each window.
                assert len(capture.read_text().splitlines()) >= 20
                printed.set()
        for task in tasks:
            task.result(timeout=10)
        assert p.wait(5) == 3, p.stderr.read()
        events = list(map(json.loads, capture.read_text().splitlines()))
        assert events[0]["peak"][2][:2] == events[20]["peak"][2][:2] == [0, "R"]
        summary = origins(capture, "".join(lines).encode(), 20)
        assert summary["refused"] == len(refusals) and summary["blocked"] >= 10
        assert summary["wait"] > summary["replay_wait"]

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

# An impossible nil after an acknowledged, long-lived value must fail
# even when diagnostics sample both clocks. Include only synthetic IDs.
with ExitStack() as stack:
    p, clients = start(stack, 1, 400, keys=20, ttl=60000)
    with clients[0].makefile("rb") as f:
        clients[0].settimeout(5)
        assert reply(f) == [b"SET", key(0), value(0, 1), b"PX", b"60000"]
        clients[0].sendall(b"+OK\r\n")
        assert reply(f) == [b"GET", key(0)]
        clients[0].sendall(b"$-1\r\n")
        out, err = p.communicate(timeout=5)
        assert p.returncode == 1 and "VERSIONS" not in out
        assert "lane=1 seq=1 GET premature expiry key_id=0 version=1 ttl_ms=60000 prior_miss=0" in err
        for field in ("set_to_reply_ns", "ack_to_get_ns", "client_wall_ms", "client_end_ns"):
            assert int(err.split(field+"=")[1].split()[0]) >= 0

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

# Hold the first SET until a later request from the same original lane
# arrives on its sibling connection. Every key must keep its own ordering.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from stream_check import verify


def split_run(sockets):
    ready = Event()
    keys = 100  # neither 40 nor 60 divides this population
    rate = 1200
    schedule = [[] for _ in range(sockets)]
    for j in range(rate):
        k = key_id(j, keys)
        schedule[k % sockets].append((j, k))
    first = key_id(0, keys) % sockets

    def serve(i, conn):
        with conn.makefile("rb") as f:
            conn.settimeout(6)
            versions = {}
            for j, k in schedule[i]:
                request = reply(f)
                if j == 0:
                    assert ready.wait(4)
                elif j % 20 == 0 and i != first:
                    ready.set()
                if (j % 20 + j // 20) % 20 in (0, 7, 14):
                    assert request == [b"SET", key(k), value(k, j + 1)]
                    versions[k] = j + 1
                    conn.sendall(b"+OK\r\n")
                else:
                    assert request == [b"GET", key(k)]
                    body = value(k, versions.get(k, 0))
                    conn.sendall(b"$%d\r\n" % len(body) + body + b"\r\n")

    with ExitStack() as stack, ThreadPoolExecutor(sockets) as pool:
        capture = Path(stack.enter_context(tempfile.TemporaryDirectory()))/"origins.jsonl"
        p, clients = start(stack, 1, rate, sockets, keys, capture=capture)
        tasks = [pool.submit(serve, i, conn) for i, conn in enumerate(clients)]
        raw, error = p.communicate(timeout=10)
        for task in tasks:
            task.result(timeout=8)
        assert not p.returncode and ready.is_set(), error
        summary = origins(capture, raw.encode(), sockets)
        assert summary["sets"] + summary["gets"] == rate
        for line in capture.read_text().splitlines()[:-1]:
            row = json.loads(line)
            for event in row["peak"][2:]:
                assert key_id(event[0], keys) % sockets == row["lane"]
    with tempfile.TemporaryDirectory() as d:
        path = Path(d)/"client"
        path.write_text(raw)
        digest = verify(path)["digest"]
        for broken in (raw.replace(" key_lanes=20", ""), raw.replace(" gets0=", " gets99="),
                       raw.replace(" sets0=", " sets0=101", 1)):
            path.write_text(broken)
            try:
                verify(path)
            except (ValueError, KeyError):
                continue
            raise AssertionError("incorrect socket assignment accepted")
    return digest


assert split_run(40) == split_run(60)
for sockets, keys in [(21, 100), (40, 20), (60, 40), (80, 100)]:
    cmd = [binary, *options, "1", str(sockets), "120", "1", str(keys)]
    assert subprocess.run(cmd, timeout=5).returncode == 2
