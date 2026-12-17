# SPDX-License-Identifier: BUSL-1.1
"""Force client and server delays independently on disposable Linux sockets."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

from network import serve

repo = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(repo / "tools"))
from stream_check import verify
from fill_report import read
from pulse_report import analyze

cpus = sorted(os.sched_getaffinity(0))
if len(cpus) < 2:
    sys.exit(77)
watcher = cpus[-1]
cmd = [sys.argv[2], "--churn-ms", "0", "--windows-stream", "--poll-workers", "1", "--watch-cpu"]
bad = subprocess.run([*cmd, "65535", "1", "20", "400", "3", "40"], timeout=5, capture_output=True)
assert bad.returncode == 1 and b"spare allowed CPU" in bad.stderr
assert subprocess.run([*cmd, "-1", "1", "20", "400", "3", "40"], timeout=5).returncode == 2

with tempfile.TemporaryDirectory() as d:
    base = Path(d) / "cycle-pulse"
    base.mkdir()
    (base / "result").write_text('{"case":"cycle-pulse","status":0}')
    with serve(str(base / "db"), mode="periodic", flush_ms=10) as (port, server):
        args = [*cmd, str(watcher), str(port), "20", "400", "3", "40"]
        with subprocess.Popen(args, stdout=subprocess.PIPE, text=True) as client:
            lines = []
            for line in client.stdout:
                lines.append(line)
                if line.startswith("WINDOW second=1 "):
                    masks = [os.sched_getaffinity(int(t.name)) for t in Path(f"/proc/{client.pid}/task").iterdir()]
                    assert {watcher} in masks and watcher not in os.sched_getaffinity(client.pid)
                    target = client
                elif line.startswith("WINDOW second=2 "):
                    target = server
                else:
                    continue
                # A blocked server cannot stop the independent observer.
                target.send_signal(signal.SIGSTOP)
                try:
                    pid, state = os.waitpid(target.pid, os.WUNTRACED)
                    assert pid == target.pid and os.WIFSTOPPED(state)
                    time.sleep(.15)
                finally:
                    target.send_signal(signal.SIGCONT)
            assert client.wait(8) == 0
    log = base / "client"
    log.write_text("".join(lines))
    assert verify(log)["commands"] == 1200
    data = read(base)
    _, _, shared, classes = analyze(data)
    assert any(.8e9 < start < 1.5e9 and end - start >= 120_000_000 for start, end in shared)
    assert classes[0]["heads"] and classes[0]["reads"]
    # Require the second pause to appear in send-to-reply time. A separate
    # guest-wide pause may also occur here, so do not forbid other overlaps.
    assert any(1.8e9 < sent < 2.5e9 and end - sent >= 100_000_000
               for _, _, sent, end, *_ in data["WATCH"]["exchanges"])
    print("verified independent observation of client and server stops", classes)
