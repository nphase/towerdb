# SPDX-License-Identifier: BUSL-1.1
"""Time out the client after a real persistence completion but before target notification."""
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import time
import uuid

from durable_report import check
from flush_trace import HEAD, EVENT, SIZE
from live_churn_trial import failure_snapshot
from network import encode
from owner_watch import sealed_recording
from reactor_group import shard
from resume_capacity import four_controllers, kill, serve, target
from spdk_group import connect


def trial(root, fua):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 1024*4096)
    layout = four_controllers(root)
    payload = b"x"*8192
    with target(root, images, "init"):
        with serve(4, "--ring", "--initialize", nvme_set=layout) as (proc, client):
            check(client.dbsize() == 0, "not empty")
            kill(proc)
    with sealed_recording(SIZE) as fd:
        with target(root, images, "pause", pollers=1, flush=("aio", fd, "pause2")) as media:
            flags = ["--test-descriptor-fua"] if fua else []
            with serve(4, "--ring", "--nvme-stats", *flags, nvme_set=layout) as (proc, client):
                observer = client.info()["reactor_owner"]
                owner = (observer+1) % 4
                candidates = (str(i).encode() for i in range(100))
                key = next(k for k in candidates if shard(k, 4) == owner)
                prefix = f"reactor_{owner}_nvme_"
                tgt = media.process
                try:
                    with closing(connect()) as peer:
                        start = time.monotonic()
                        peer.socket.sendall(encode("SET", key, payload))
                        peer.socket.settimeout(5)
                        try:
                            peer.socket.recv(1)
                        except TimeoutError:
                            pass
                        else:
                            raise ValueError("early response or closed socket")
                        pid, status = os.waitpid(tgt.pid, os.WUNTRACED | os.WNOHANG)
                        check(pid == tgt.pid and os.WIFSTOPPED(status), "missing delayed barrier")
                        failure_snapshot(client, root, "run", time.monotonic()-start)
                    # No client retries and no later read of this SET response.
                finally:
                    tgt.send_signal(signal.SIGCONT)
                deadline = time.monotonic()+5
                while time.monotonic() < deadline:
                    info = client.info()
                    if info[f"reactor_{owner}_async_commits"] == 1:
                        break
                    time.sleep(.001)
                else:
                    raise ValueError("commit never completed")
                kill(proc)
            captures = [json.loads(s) for s in (root/"failure.jsonl").read_text().splitlines()]
            kind = "descriptor" if fua else "flush"
            check(captures[1]["nvme"][owner][kind+"_pending"] == 1, "missed stalled command")
            final = {k[len(prefix):]: v for k, v in info.items() if k.startswith(prefix)}
        v, mode, n, errors = HEAD.unpack(os.pread(fd, HEAD.size, 0))
        check((v, mode, errors) == (1, 1, 0) and 0 < n < 10000, "missing command trace")
        ops = [[chr(k), end-start] for i, k, start, _, end in
               EVENT.iter_unpack(os.pread(fd, n*EVENT.size, HEAD.size)) if k != ord("R") and i == owner]
    with target(root, images, "cold"):
        with serve(4, "--ring", nvme_set=layout) as (proc, client):
            check(client.dbsize() == 1 and client.get(key) == payload and client.pttl(key) == -1,
                  "missing unconfirmed value")
            kill(proc)
    return dict(fua=fua, observer=observer, owner=owner, ops=ops, captures=captures,
                final=final, confirmed=False, recovered_bytes=len(payload))


if __name__ == "__main__":
    with Path(sys.argv[1]).open("x") as out:
        for fua in (False, True):
            with tempfile.TemporaryDirectory() as tmp:
                record = trial(Path(tmp), fua)
                print(json.dumps(record, sort_keys=True), file=out, flush=True)
