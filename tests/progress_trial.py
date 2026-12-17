# SPDX-License-Identifier: BUSL-1.1
"""Use only with the disposable isolated SPDK target in ci/stall.sh."""
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import sys
import time

from expiry_churn import FIXED, KEYS, check_all, ids_for_owners, key, put, value
from network import encode, reply
from spdk_group import connect, env, serve
from watch_trial import watch


def calibration(path, runtime):
    observations = []
    with (path / "server").open("x") as log, serve(
        1, "--initialize", "--trace-progress", "--ring", stdout=log,
        seastar=runtime == "seastar", limit=32
    ) as (p, client), closing(connect()) as probe:
        assert client.set(key(0), value(0))
        for pause in (False, True):
            start = time.monotonic_ns()
            probe.socket.sendall(encode("GET", key(0)))
            stopped = resumed = 0
            if pause:
                time.sleep(.025)
                stopped = time.monotonic_ns()
                # Only this child is paused. The target keeps running.
                p.send_signal(signal.SIGSTOP)
                try:
                    time.sleep(.15)
                finally:
                    p.send_signal(signal.SIGCONT)
                    resumed = time.monotonic_ns()
            assert reply(probe.stream) == value(0)
            end = time.monotonic_ns()
            observations.append(dict(start=start, stopped=stopped, resumed=resumed, end=end))
            time.sleep(.05)
        assert client.info()["async_gets"] == 2
    return dict(case=path.name, observations=observations)


def run(path, target):
    _, runtime, width, layout, rep = path.name.split("-")
    n = int(width)
    assert (runtime, n) in (("native", 1), ("native", 4), ("seastar", 1))
    assert layout in ("tight", "room") and rep in ("1", "2")
    limit = KEYS // n
    fixed, mutable = ids_for_owners(n, limit)
    live = [f + m[:limit-len(f)] for f, m in zip(fixed, mutable)]
    opts = ["--ring", "--ring-start-pct", "94", "--work-budgets", "--group-sets", "8",
            "--async-reclaim", "--coalesce-reclaim", "--async-probes", "--trace-progress",
            "--resume-gets", "queued", "--pace-groups", "--expiry-budget", "8", "--async-expiry"]
    if n > 1:
        opts += ["--adaptive-wake", "--poll-us", "250"]
    with (path / "server").open("x") as log, serve(
        n, "--initialize", *opts, stdout=log, limit=limit, seastar=runtime == "seastar"
    ) as (p, peer):
        assert not peer.info()["cache_mib"]
        put(peer, [k for part in live for k in part])
        assert peer.dbsize() == KEYS
        fields = ("keys", "checkpoints", "storage_refusals", "rejected_commands", "logical_bytes",
                  "pages_read", "pages_written", "commit_generations", "async_expiry",
                  "ring_start_pct", "async_reclaim")
        def counters():
            meta = peer.info()
            return {k: meta[k] for k in fields}
        before = counters()
        # The client repeats the same 12,000-key preload in every run.
        cmd = ["taskset", "-c", "10,11", "./latency", "--capacity", "--windows-local",
               "--poll-workers", "2", "--auth", "6380", "16", "16000", "60", str(FIXED), "8192"]
        with (path / "client").open("x") as out:
            proc = watch(cmd, env, out, p.pid, target)
            assert proc.returncode in (0, 3), proc.returncode
        after = counters()
        print(path.name, before, after, flush=True)
    # Verify the full resident population after reopening with the default sweep.
    with serve(n, "--ring", limit=limit, startup=90) as (_, peer):
        check_all(peer, live, [])
    return dict(case=path.name, owners=n, runtime=runtime, layout=layout, status=proc.returncode,
                before=before, after=after, recovered=KEYS)


if __name__ == "__main__":
    path = Path(sys.argv[1])
    os.sched_setaffinity(0, {9})
    if path.name.startswith("progress-cal-"):
        row = calibration(path, path.name.split("-")[-1])
    else:
        row = run(path, int(sys.argv[2]))
    (path / "result").write_text(json.dumps(row) + "\n")
    print("verified", path.name, flush=True)
