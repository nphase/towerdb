# SPDX-License-Identifier: BUSL-1.1
"""Compare the wire stream and trace timing on irregular lane and worker counts."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import select
import socket
import subprocess
import sys
import threading

from network import reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from dispatch_report import inspect, split

exe = sys.argv[1]
clients, rate, count = 5, 503, 17


def run(workers):
    observed = [[] for _ in range(clients)]
    gate = threading.Event()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        listener.settimeout(8)
        port = listener.getsockname()[1]

        def serve_lane(sock, lane):
            with sock, sock.makefile("rb") as stream:
                sock.settimeout(5)
                for seq, _ in enumerate(range(lane, 2 * rate, clients)):
                    op, k, *body = reply(stream)
                    key = int.from_bytes(k[:8], "little")
                    assert 0 <= key < count and k[8:] == bytes(range(248))
                    data = k[:8] + b"x" * 8184
                    assert (op == b"GET" and not body) or (op == b"SET" and body == [data])
                    observed[lane].append((op, key))
                    # Lane 0 and lane 2 share a worker for N=1 and N=2.
                    # Waiting for the first socket would deadlock this test.
                    if lane == seq == 0:
                        assert gate.wait(4)
                    if lane == 2 and seq == 5:
                        gate.set()
                    assert not select.select([sock], [], [], 0)[0], "pipelined before a complete reply"
                    if op == b"GET":
                        response = b"$8192\r\n" + data + b"\r\n"
                    elif seq % 2:
                        response = b"-OOM storage capacity reached\r\n"
                    else:
                        response = b"+OK\r\n"
                    sock.sendall(response[:1])
                    sock.sendall(response[1:])

        def server():
            sock, _ = listener.accept()
            with sock, sock.makefile("rb") as stream:
                for i in range(count):
                    k = i.to_bytes(8, "little")
                    assert reply(stream) == [b"SET", k + bytes(range(248)), k + b"x" * 8184]
                    sock.sendall(b"+OK\r\n")
            with ThreadPoolExecutor(clients) as pool:
                tasks = [pool.submit(serve_lane, listener.accept()[0], i) for i in range(clients)]
                for task in tasks:
                    task.result(10)

        with ThreadPoolExecutor(1) as pool:
            result = pool.submit(server)
            flags = ["--poll-workers", str(workers)] if workers else []
            window_mode = "--windows-local" if workers == 2 else "--windows"
            proc = subprocess.run([exe, "--capacity", "--trace-dispatch", window_mode, *flags,
                                   str(port), str(clients), str(rate), "2", str(count), "8192", "4", "90"],
                                  text=True, capture_output=True, timeout=12)
            result.result(10)
    assert proc.returncode == 3, proc.stderr
    row, times, windows = {}, [], []
    start = None
    for line in proc.stdout.splitlines():
        if line.startswith("LOOPBACK_START "):
            assert start is None
            start = int(line.split()[1])
            continue
        if line.startswith("TIMING "):
            times.append(line)
            continue
        label, *fields = line.split()
        if label.startswith("keys="):
            fields.insert(0, label)
            label = "plan"
        entry = dict((k, int(v)) for k, v in (s.split("=") for s in fields))
        if label == "WINDOW":
            windows.append(entry)
        else:
            row[label] = entry
    assert bool(start) == (workers == 2)
    summary = inspect(times, row)
    assert bool(summary["all"]["armed"]) == (not workers)
    assert row["plan"].get("poll_workers", 0) == workers
    assert row["CAPACITY"]["refused"] > 0 and row["DISPATCH"]["after_get"] > 0
    assert len(windows) == 2
    for i, win in enumerate(windows):
        part = times[i * rate:(i + 1) * rate]
        elapsed = [int(s.split()[-1]) - int(s.split()[4]) for s in part if s.split()[3] == "GET"]
        if start:
            peak = max((s.split() for s in part), key=lambda s: int(s[-1]) - int(s[-2]))
            assert win["peak_due_ns"] == int(peak[4]) and win["peak_sent_ns"] == int(peak[-2])
            assert win["peak_end_ns"] == int(peak[-1]) and win["peak_get"] == int(peak[3] == "GET")
            assert 0 < win["peak_gap_ns"] <= win["peak_gap_end_ns"] - win["peak_sent_ns"]
            assert win["peak_gap_end_ns"] <= win["peak_end_ns"]
            blocked = dispatch = 0
            for j, line in enumerate(part, i * rate):
                fields = line.split()
                if fields[3] == "GET":
                    due = int(fields[4])
                    prior = int(times[j - clients].split()[-1]) if j >= clients else 0
                    blocked += max(0, prior - due)
                    dispatch += int(fields[-2]) - due
            assert win["blocked_ns"] == blocked and win["other_ns"] == dispatch - blocked
        else:
            assert not any(k.startswith("peak_") for k in win)
        assert win["second"] == i + 1 and win["gets"] == len(elapsed)
        assert win["refused"] == sum(" REFUSED " in s for s in part)
        assert win["late"] == sum(n >= 250000 for n in elapsed)
        assert win["backlog"] == sum(int(s.split()[-1]) > (i+1)*10**9 for s in times[:(i+1)*rate])
    for broken in (times[1:], times[:-1], [times[1], times[0], *times[2:]]):
        try:
            inspect(broken, row)
        except ValueError:
            continue
        raise AssertionError("invalid dispatch trace accepted")
    return observed


baseline = run(0)
assert run(1) == baseline and run(2) == baseline
assert split(100, 110, 115, 116, 117, 130, 10, False) == ((10, 5, 0, 1, 1, 13), False)
assert split(100, 70, 75, 110, 120, 130, 10, False) == ((0, 0, 10, 0, 10, 10), True)
assert split(100, None, -1, 102, 102, 109, 10, True) == ((0, 0, 0, 2, 0, 7), False)
for flags in (["--poll-workers", "0"], ["--poll-workers", "2"], ["--poll-workers", "1x"],
              ["--poll-workers", "1", "--spin-us", "0"], ["--trace-client", "--trace-dispatch"],
              ["--poll-workers", "1", "--tls", "host", "ca", "cert", "key"]):
    assert subprocess.run([exe, *flags, "1", "1", "10", "1"], capture_output=True).returncode == 2
for flag in ("--windows", "--trace-dispatch"):
    assert subprocess.run([exe, flag, "1", "1", "5000000", "1"], capture_output=True).returncode == 2
