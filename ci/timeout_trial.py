# SPDX-License-Identifier: BUSL-1.1
"""Stop a disposable four-owner SPDK server until the real TLS client times out."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from threading import Event
from unittest.mock import patch

import live_churn_trial as trial
from durable_report import check


def run(root, folder, late_exit=False, owner_lanes=False):
    out = folder/("1-owner" if owner_lanes else "1-G")
    original_serve = trial.serve
    original_output = subprocess.check_output
    server = None
    delayed = []
    wait = subprocess.Popen.wait

    def wait_after_kill(proc, timeout=None):
        # Model a late confirmation on the real dying server and target
        # only. The follow-up wait must actually reap each of them.
        error = sys.exception()
        if (late_exit and len(delayed) < 2 and timeout == 15 and isinstance(error, subprocess.CalledProcessError)
                and b"interrupted stream sealed for verify-cut" in (error.stderr or b"")):
            delayed.append(proc)
            raise subprocess.TimeoutExpired(proc.args, timeout)
        return wait(proc, timeout)

    @contextmanager
    def tracked(*args, **kwargs):
        nonlocal server
        with original_serve(*args, **kwargs) as (proc, client):
            server = proc
            try:
                yield proc, client
            finally:
                server = None

    def intercept(cmd, *args, **kwargs):
        if (len(cmd) < 12 or cmd[0] != "taskset" or Path(cmd[5]).name != "live_churn.py"
                or cmd[6] != "run"):
            return original_output(cmd, *args, **kwargs)
        log = Path(cmd[8])
        check(server is not None and cmd[9:11] == ["127.0.0.1", "6502"] and
              log == out/"stream.txt", "unexpected test server or client")
        done = Event()

        def stall():
            while not done.wait(.01):
                if log.exists() and b"WINDOW second=1 " in log.read_bytes():
                    server.send_signal(signal.SIGSTOP)
                    try:
                        check(done.wait(20), "client did not time out")
                    finally:
                        server.send_signal(signal.SIGCONT)
                    return
            raise AssertionError("no complete first window before client exit")

        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(stall)
            try:
                return original_output(cmd, *args, **kwargs)
            finally:
                done.set()
                worker.result()

    with patch.dict(os.environ, TOWER_PASSWORD=trial.env["TOWER_PASSWORD"]), \
            patch.object(trial, "serve", tracked), patch.object(subprocess, "check_output", intercept), \
            patch.object(subprocess.Popen, "wait", wait_after_kill):
        try:
            if owner_lanes:
                from rate_sweep import Case
                cases = [Case("1-owner", 4000, 30, True, False, "plain", owner_lanes=True)]
                trial.run(root, folder, 16000, 30, 4000, 95, None, sockets=480, owner_window=16,
                          sweep=cases, paired_verifier=True)
            else:
                trial.run(root, folder, 16000, 70, 16000, 95, "GF", settle=True, read_seconds=10,
                          capture_window=(1, 3), capture_cpu=late_exit)
        except subprocess.CalledProcessError as error:
            if late_exit:
                check(len(delayed) == 2 and len(set(delayed)) == 2 and
                      all(p.returncode == -signal.SIGKILL for p in delayed) and
                      len(getattr(error, "__notes__", ())) == 2, "missing late exit confirmation")
                print("confirmed server and target exits after simulated wait timeouts")
            check(b"TCP receive timeout" in (error.stderr or b"") and
                  b"interrupted stream sealed for verify-cut" in error.stderr, "unexpected client failure")
        else:
            raise AssertionError("timed-out benchmark succeeded")
    report = json.loads((out/"interrupted.json").read_text())["recovered"]
    cut = report["interrupted"]
    check((out/"failure.jsonl").is_file() and not (out/"verified.json").exists()
          and not (folder/"2-F").exists() and (owner_lanes or not (out/"stream.txt.capture").stat().st_size)
          and report["checked"] == 16000 and not report["complete"] and "deadlines" not in report
          and report["live"]["first"] + report["checked"] == 10**11
          and cut["acknowledged_sets"] >= (600 if owner_lanes else 2400) and cut["complete_seconds"] >= 1
          and cut["unresolved_commands"] > 0, "incomplete timeout evidence")
    print("verified after timeout", report["checked"], "IDs,", cut["acknowledged_sets"],
          "acknowledged SETs,", len(cut["pending"]), "unresolved SETs")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--late-exit", action="store_true", help="simulate both first shutdown waits timing out")
    cli.add_argument("--owner-lanes", action="store_true", help="interrupt 480 partitioned connections")
    args = cli.parse_args()
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as d:
        run(Path(d), args.output, args.late_exit, args.owner_lanes)
