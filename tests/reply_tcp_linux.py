# SPDX-License-Identifier: BUSL-1.1
"""Exercise both response brackets and restart on a disposable SPDK file target."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
from resume_capacity import HOST, env, serve, target
from allocator_trial import OPTIONS
from cycle_ledger import replay
from cycle_trial import verify_versions
from durable_report import check
from fill_report import read
from owner_watch import sealed_recording
from pcie_trace import REQUEST
import reply_tcp
import request_gaps
import request_tcp
from tls import certificates


def trial(output):
    count = 16000
    path = output/"cycle-replytcp-16000-mtls-800-packed-1"
    path.mkdir(parents=True)
    os.sched_setaffinity(0, {9})
    scratch = dict(slot=1, serial="TOWER0001", pci=None, trace=True)
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        certificates(root)
        images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
        for i, image in enumerate(images):
            with image.open("xb") as f:
                f.truncate(1 << 30 if i == 0 else 64*4096)
        cmd = ["taskset", "-c", "10,11", "./latency_scratch", "--trace-requests",
               "--churn-ms", "100", "--windows-gaps", "--poll-workers", "2",
               "--tls", HOST, root/"server-ca.crt", root/"client.crt", root/"client.key",
               "6502", "20", "16000", "1", "800"]
        with target(root, images, 0), ExitStack() as stack:
            fd = stack.enter_context(sealed_recording(count*REQUEST.size))
            gaps = stack.enter_context(request_gaps.record())
            tcp = stack.enter_context(request_tcp.record())
            settings = dict(env, TOWER_SCRATCH_GAPS_FD=str(gaps), TOWER_SCRATCH_TCP_FD=str(tcp))
            with reply_tcp.capture(path, scratch, count=count) as probe:
                with serve(4, "--initialize", *OPTIONS, "--pack-reclaim", "--scale-reclaim",
                           request_fd=fd, scratch=probe, mtls=(HOST, root), startup=120) as (proc, client):
                    data = subprocess.check_output(cmd, timeout=300, env=settings, pass_fds=(gaps, tcp))
                    check(client.info()["storage_refusals"] == 0, "refused writes")
                    proc.kill()
                    check(proc.wait(10) == -signal.SIGKILL, "expected process loss")
                (path/"client").write_bytes(data)
                (path/"requests.bin").write_bytes(os.pread(fd, count*REQUEST.size, 0))
                (path/"result").write_text(json.dumps(dict(case=path.name)))
                request_tcp.save(path/"requests.tcp", tcp, data)
                request_gaps.save(path/"gaps.bin", gaps, data)
                row = read(path)
                _, versions, digest = replay(row)
                check(row["VERSIONS"] == {f"k{i}": v for i, v in enumerate(versions)}, "ledger mismatch")
                time.sleep(.12)
                with serve(4, "--ring", scratch=scratch, mtls=(HOST, root), startup=120) as (_, client):
                    checked = verify_versions(client, versions, True)
    compact = dict(checked=checked, digest=digest, **{k: row[k] for k in ("plan", "LOAD", "GET", "SET",
                                                                       "CAPACITY", "DISPATCH", "GET_LATE")})
    (path/"verified").write_text(json.dumps(compact, sort_keys=True)+"\n")
    print("checked", checked, "GET p99 ns", row["GET"]["p99_ns"], flush=True)


if __name__ == "__main__":
    trial(Path(sys.argv[1]))
