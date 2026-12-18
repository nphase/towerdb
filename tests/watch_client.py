# SPDX-License-Identifier: BUSL-1.1
"""Force client and server delays independently on disposable Linux sockets."""
from contextlib import closing
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from network import Client, serve
from reactor_group import shard

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "tools"))
from stream_check import verify
from fill_report import read
from pulse_report import analyze
from owner_watch import NS, STRIDE, compare, extract_origin, read_timing, recorder, snapshot

cpus = sorted(os.sched_getaffinity(0))
if len(cpus) < 2:
    sys.exit(77)
watcher = cpus[-1]
cmd = [sys.argv[2], "--churn-ms", "0", "--windows-stream", "--poll-workers", "1", "--watch-cpu"]
bad = subprocess.run([*cmd, "65535", "1", "20", "400", "3", "40"], timeout=5, capture_output=True)
assert bad.returncode == 1 and b"spare allowed CPU" in bad.stderr
assert subprocess.run([*cmd, "-1", "1", "20", "400", "3", "40"], timeout=5).returncode == 2

assert subprocess.run([*cmd[:-1], "--watch-origin", "1", "20", "400", "3", "40"], timeout=5).returncode == 2

for invalid in [watcher, 65535]:
    bad = subprocess.run([*cmd, str(watcher), "--report-cpu", str(invalid), "1", "20", "400", "3", "40"],
                         timeout=5, capture_output=True)
    assert bad.returncode == 1 and b"reporter needs a distinct spare" in bad.stderr
assert subprocess.run([*cmd[:-1], "--report-cpu", "1", "1", "20", "400", "3", "40"], timeout=5).returncode == 2

with tempfile.TemporaryDirectory() as d, recorder(1) as fd:
    base = Path(d) / "cycle-pulse"
    base.mkdir()
    (base / "result").write_text('{"case":"cycle-pulse","status":0}')
    def reject_fd(handle, *options):
        result = subprocess.run([sys.argv[1], "--file", base / "invalid", *options,
                                 "--owner-watch-fd", str(handle)], capture_output=True,
                                pass_fds=(handle,), timeout=5)
        assert result.returncode and b"owner watch" in result.stderr.replace(b"-", b" ")
        assert not list(base.glob("invalid*"))
    raw = os.memfd_create("unsealed")
    try:
        os.ftruncate(raw, STRIDE)
        reject_fd(raw, "--reactor")
    finally:
        os.close(raw)
    reject_fd(fd)
    reject_fd(fd, "--reactor", "--trace-progress")
    reject_fd(fd, "--reactor", "--shards", "2")
    with serve(str(base / "db"), mode="periodic", flush_ms=10, reactor=True, watch_fd=fd) as (port, server):
        dedicated = ["--report-cpu", str(cpus[-2])] if len(cpus) >= 3 else []
        args = [*cmd, str(watcher), "--watch-origin", *dedicated, "--announce-start",
                str(port), "20", "400", "3", "40"]
        with subprocess.Popen(args, stdout=subprocess.PIPE, text=True) as client:
            lines = []
            schedule = None
            for line in client.stdout:
                if not line.startswith("SCHEDULE_NS "):
                    lines.append(line)
                    continue
                # Printing the first window can lag behind arrivals under
                # sanitizers. Drive both pauses from the announced clock.
                assert schedule is None
                schedule = int(line.split()[1])
                for second, target in enumerate((client, server), 1):
                    due = schedule + second * NS
                    time.sleep(max(0, (due - time.monotonic_ns())/NS))
                    if target is client:
                        masks = [os.sched_getaffinity(int(t.name)) for t in Path(f"/proc/{client.pid}/task").iterdir()]
                        assert {watcher} in masks and watcher not in os.sched_getaffinity(client.pid)
                        if dedicated:
                            assert os.sched_getaffinity(client.pid) == {cpus[-2]}
                            assert set(cpus[:-2]) in masks
                            assert sum(cpus[-2] in mask for mask in masks) == 1
                    target.send_signal(signal.SIGSTOP)
                    try:
                        pid, state = os.waitpid(target.pid, os.WUNTRACED)
                        assert pid == target.pid and os.WIFSTOPPED(state)
                        time.sleep(.15)
                    finally:
                        target.send_signal(signal.SIGCONT)
            assert client.wait(8) == 0
        # Ensure the loop has marked progress after the final scheduled slot.
        with closing(Client(port)) as control:
            assert control("PING") == b"+PONG"
        # The recording must survive abrupt server loss.
        server.kill()
        assert server.wait(5) == -signal.SIGKILL
    origin, payload = extract_origin("".join(lines).encode())
    assert origin == schedule
    log = base / "client"
    log.write_bytes(payload)
    assert verify(log)["commands"] == 1200
    data = read(base)
    assert data["plan"].get("report_cpu") == (cpus[-2] if dedicated else None)
    _, _, shared, classes = analyze(data)
    assert any(.8e9 < start < 1.5e9 and end - start >= 120_000_000 for start, end in shared), shared
    assert classes[0]["heads"] and classes[0]["reads"]
    # Require the second pause to appear in send-to-reply time. A separate
    # guest-wide pause may also occur here, so do not forbid other overlaps.
    assert any(1.8e9 < sent < 2.5e9 and end - sent >= 100_000_000
               for _, _, sent, end, *_ in data["WATCH"]["exchanges"])
    records = snapshot(fd, 1, origin, 3_000_000_000 + data["LOAD"]["drain_ns"])
    assert not records[0]["io"]
    assert any(1.7e9 < start < 2.5e9 and end - start >= 100_000_000
               for _, start, end, _ in records[0]["phases"])
    common, _, groups = compare(records, shared, data["WATCH"]["exchanges"], 3_000_000_000)
    assert common and (groups["All owners"][0] or groups["All seven"][0])
    print("verified independent observation of client and server stops", classes)


def visit_owners(control):
    # PING is local to the socket owner. The other reactor may still be
    # starting its recorder, or have no mark past the last full second.
    # Require an actual round trip to each shard, even on an empty store.
    for owner in range(2):
        key = next(bytes([i]) for i in range(256) if shard(bytes([i])) == owner)
        assert control("GET", key) is None


# Use the extended mapping for both owners, with the original format
# still exercised above. Hold the server inside a complete clock second.
with tempfile.TemporaryDirectory() as d, recorder(2, timing=True) as fd:
    with serve(d + "/db", shards=2, reactor=True, watch_fd=fd) as (port, server), \
            closing(Client(port)) as control:
        visit_owners(control)
        origin = time.monotonic_ns()
        begin = origin + (-origin % NS)
        time.sleep(max(0, (begin - time.monotonic_ns())/NS) + .05)
        server.send_signal(signal.SIGSTOP)
        try:
            pid, state = os.waitpid(server.pid, os.WUNTRACED)
            assert pid == server.pid and os.WIFSTOPPED(state)
            time.sleep(.10)
        finally:
            server.send_signal(signal.SIGCONT)
        visit_owners(control)
        end = (time.monotonic_ns()//NS + 1)*NS
        time.sleep(max(0, (end - time.monotonic_ns())/NS))
        visit_owners(control)
        server.kill()
        assert server.wait(5) == -signal.SIGKILL
    records = snapshot(fd, 2, origin, end-origin, timing=True)
    series = read_timing(fd, 2, origin, end-origin, records)
    for record, bins in zip(records, series):
        assert any(b-a >= 90_000_000 for _, a, b, _ in record["phases"])
        assert all(not any(row[:12]) for row in bins)  # No SPDK in this fixture.
        assert sum(row[16] for row in bins) > 0
