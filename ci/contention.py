# SPDX-License-Identifier: BUSL-1.1
"""Bounded CPU sharing inside the disposable Linux SPDK fixture."""
from contextlib import contextmanager, ExitStack
import json
import os
import signal
import subprocess
import sys
import time

# CPU 1 polls the target. CPU 2 services owner zero and controller admin.
# The same workload uses two client CPUs in every case.
CPUS = {"alone": (), "target": (1,), "first": (2,), "shared": (1, 2, 10, 11),
        "clients": (10, 11), "both": (1, 2)}


@contextmanager
def contend(output, variant, serve, *args, **kwargs):
    from durable_report import check
    from network_trial import process, ticks

    # Start competitors after server setup. Keep them through SIGTERM,
    # including when the client failed. Reap them before recovery.
    result = dict(cpus=CPUS[variant], hz=os.sysconf("SC_CLK_TCK"))
    with ExitStack() as cleanup, serve(*args, **kwargs) as (server, client):
        peers = []
        for cpu in result["cpus"]:
            peer = cleanup.enter_context(process(
                ["taskset", "-c", str(cpu), sys.executable, "-B", __file__, "--busy"],
                proxy=True, stdout=subprocess.PIPE))
            check(peer.stdout.readline() == b"ready\n" and os.sched_getaffinity(peer.pid) == {cpu},
                  "contender affinity")
            peers.append(peer)
        initial = [ticks(p) for p in peers]
        start = time.monotonic_ns()
        try:
            yield server, client
        finally:
            result["peer_ticks"] = [ticks(p)-n for p, n in zip(peers, initial)]
            stop = time.monotonic_ns()
            result["active_ns"] = stop-start
            result["running"] = server.poll() is None
            if result["running"]:
                server.terminate()
            try:
                result["exit"] = server.wait(12)
            except subprocess.TimeoutExpired:
                server.kill()
                result["exit"] = server.wait()
                raise
            finally:
                result["shutdown_ns"] = time.monotonic_ns()-stop
                (output / "shutdown").write_text(json.dumps(result) + "\n")
                print("SHUTDOWN", output.name, json.dumps(result), flush=True)
            check(result["running"] and result["exit"] == 0, "unexpected server exit")
            check(all(p.poll() is None for p in peers), "competitor exited early")


if __name__ == "__main__" and sys.argv[1:] == ["--busy"]:
    # A forgotten worker must not survive the experiment indefinitely.
    signal.alarm(130)
    print("ready", flush=True)
    while True:
        pass
