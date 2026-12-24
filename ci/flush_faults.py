# SPDX-License-Identifier: BUSL-1.1
"""Fail either file sync on a private SPDK target and reopen through the stock target."""
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

from durable_report import check
from flush_trace import HEAD, EVENT, SIZE
from network import Client, encode
from owner_watch import sealed_recording
from resume_capacity import kill, target
from spdk_group import command, env, serve, wait_port


def trial(root, fault, seastar, fua=False):
    # Keep the four-controller fixture. Only the first is addressed here.
    disks = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in disks:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 1024*4096)
    old, new = b"a"*8192, b"b"*8192
    with target(root, disks, "init"):
        with serve(1, "--ring", "--initialize") as (proc, admin):
            check(admin.set("key", old), "seed")
            kill(proc)
    with sealed_recording(SIZE) as fd:
        with target(root, disks, "test", pollers=1, flush=("aio", fd, fault)):
            extra = ["--test-descriptor-fua"] if fua else []
            args = command(1, "--ring", *extra, seastar=seastar)
            with subprocess.Popen(args, env=env) as proc:
                try:
                    wait_port("127.0.0.1", 6380, 15, proc)
                    with closing(Client(6380)) as c:
                        check(c("AUTH", env["TOWER_PASSWORD"]) == b"+OK" and c("GET", "key") == old, "baseline")
                        c.socket.sendall(encode("SET", "key", new))
                        try:
                            response = c.stream.readline()
                        except ConnectionResetError:
                            response = b""
                        check(response == (b"" if fault else b"+OK\r\n"), "wrong SET reply")
                    if fault:
                        check(proc.wait(12) != 0, "expected fail-stop")
                    else:
                        kill(proc)
                finally:
                    if proc.poll() is None:
                        kill(proc)
        version, mode, count, errors = HEAD.unpack(os.pread(fd, HEAD.size, 0))
        check((version, mode, errors) == (1, 1, int(bool(fault))) and 0 < count < 1000, "target counters")
        samples = list(EVENT.iter_unpack(os.pread(fd, count*EVENT.size, HEAD.size)))
        ops = "".join(chr(r[1]) for r in samples if chr(r[1]) != "R")
        check(ops == ("WF" if fault and fault.endswith("1") else "WFP" if fua else "WFWF"),
              f"wrong publication order {ops}")
        submit_error = bool(fault and fault.startswith("submit"))
        check(all(done >= returned >= start > 0 for _, _, start, returned, done in samples[:-1])
              and 0 < samples[-1][2] <= samples[-1][3] and
              (samples[-1][4] == 0 if submit_error else samples[-1][4] >= samples[-1][3]),
              "unexpected completion")
    with target(root, disks, "cold"):
        with serve(1, "--ring") as (proc, admin):
            got = admin.get("key")
            earlier = ops == "WF" or (fua and fault == "submit2")
            check(admin.dbsize() == 1 and got == (old if earlier else new), "wrong recovered bytes")
            kill(proc)
    return dict(runtime="seastar" if seastar else "native", fault=fault, errors=errors, ops=ops,
                acknowledged=bool(response), recovered="old" if got == old else "new")


if __name__ == "__main__":
    with Path(sys.argv[1]).open("x") as out:
        for runtime in (False, True):
            for failure in ("submit1", "complete1", "submit2", "complete2", None):
                with tempfile.TemporaryDirectory() as tmp:
                    result = trial(Path(tmp), failure, runtime)
                print(json.dumps(result), file=out, flush=True)
