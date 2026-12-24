# SPDX-License-Identifier: BUSL-1.1
"""Check the opt-in INFO counters against a separate stock SPDK target."""
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import uuid

from durable_report import check
from network import encode, reply
from reactor_group import shard
from resume_capacity import four_controllers, kill, serve, target
from spdk_group import connect


def stalled_read(proc, client, keys, value):
    observer = client.info()["reactor_owner"]
    owner = (observer + 1) % len(keys)
    prefix = f"reactor_{owner}_nvme_read_"
    with closing(connect()) as peer:
        before = client.info()[prefix+"commands"]
        proc.send_signal(signal.SIGSTOP)
        try:
            pid, status = os.waitpid(proc.pid, os.WUNTRACED)
            check(pid == proc.pid and os.WIFSTOPPED(status), "target did not stop")
            peer.socket.sendall(encode("GET", keys[owner][1]))
            deadline = time.monotonic()+2
            while time.monotonic() < deadline:
                info = client.info()
                check(info[prefix+"commands"] == before, "early completion")
                if info[prefix+"oldest_ns"] >= 5_000_000:
                    check(info[prefix+"pending"] == 1, "expected one pending read")
                    break
                time.sleep(.001)
            else:
                raise ValueError("missing live read")
        finally:
            proc.send_signal(signal.SIGCONT)
        check(reply(peer.stream) == value, "delayed read")
        return dict(owner=owner, observer=observer, age_ns=info[prefix+"oldest_ns"],
                    pending=info[prefix+"pending"], before=before)


def trial(root, n, seastar):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 4096 * 4096)
    opts = dict(seastar=seastar, nvme_set=four_controllers(root) if n > 1 else None)
    candidates = [str(i).encode() for i in range(200)]
    keys = [[k for k in candidates if shard(k, n) == i][:7] for i in range(n)]
    values = [bytes([i+1])*8192 for i in range(7)]
    with target(root, images, "stats", pollers=1) as counters:
        with serve(n, "--initialize", "--ring", "--nvme-stats", "--cache-mib", "0",
                   "--coalesce-mset", **opts) as (proc, client):
            initial = client.info()
            first = counters()
            check(initial["nvme_stats"] == 1, "stats disabled")
            for group in keys:
                batch = dict(zip(group, values))
                check(len(group) == 7 and client.msetnx(batch) and not client.msetnx(batch), "conditional insert")
                for key, data in batch.items():
                    check(client.get(key) == data, "initial read")
                check(client.set(group[0], values[1]) and client.get(group[0]) == values[1], "replacement")
            pause = stalled_read(counters.process, client, keys, values[1]) if n == 4 else None
            final = client.info()
            last = counters()
            kill(proc)
        rows = []
        for i in range(n):
            prefix = f"reactor_{i}_nvme_" if n > 1 else "nvme_"
            stats = {k[len(prefix):]: v for k, v in final.items() if k.startswith(prefix) and k != "nvme_stats"}
            check(len(stats) == 36 and all(initial[prefix+k] == 0 for k in stats), "nonzero start or unexpected fields")
            rows.append(dict(stats=stats, reads=last["num_read_ops"][i]-first["num_read_ops"][i],
                             writes=last["num_write_ops"][i]-first["num_write_ops"][i]))

        def total(sample):
            return sum(g["completed_nvme_io"] for g in sample["groups"])

        completed = total(last)-total(first)
        # Reopen with diagnostics off to check both the data and the default.
        with serve(n, "--ring", **opts) as (proc, client):
            check("nvme_stats" not in client.info() and client.dbsize() == 7*n, "reopened state")
            for group in keys:
                for j, key in enumerate(group):
                    check(client.get(key) == values[j or 1], "reopened bytes")
            kill(proc)
        return dict(runtime="seastar" if seastar else "native", owners=rows, completed=completed, pause=pause)


if __name__ == "__main__":
    from flush_report import validate_stats
    # Fail during option validation, before any controller is opened.
    for args in ([], ["--reactor", "--durability", "periodic"],
                 ["--reactor", "--trace-progress"], ["--reactor", "--owner-watch-fd", "5"]):
        failed = subprocess.run(["./towerd", "--nvme-tcp", "unused", "--nvme-stats", *args],
                                capture_output=True, timeout=5)
        check(failed.returncode and b"--nvme-stats requires a durable SPDK reactor" in failed.stderr,
              "unsupported stats options")
    with Path(sys.argv[1]).open("x") as out:
        for n, seastar in ((1, False), (1, True), (4, False)):
            with tempfile.TemporaryDirectory() as tmp:
                row = trial(Path(tmp), n, seastar)
                print(json.dumps(row, sort_keys=True), file=out, flush=True)
                validate_stats(row)
