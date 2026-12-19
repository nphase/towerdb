# SPDX-License-Identifier: BUSL-1.1
"""Interrupt one multi-key operation per controller in a disposable Linux SPDK fixture."""
from contextlib import redirect_stdout
import json
import os
from pathlib import Path
import socket
import ssl
import sys
import tempfile
from threading import Barrier
import uuid

import redis
from resume_capacity import HOST, certificates, env, four_controllers, kill, serve, target
from durable_report import check
from group_witness import owner, verify, write
from network import encode, reply

GROUPS = 8
CONFIG = ("--ring", "--async-reclaim", "--coalesce-reclaim", "--pack-reclaim")


def interrupt(client, proc, wire, path, verb, round_no, groups=GROUPS):
    # Three owners receive the normal reply before the last request goes
    # onto a fourth TLS socket. Suppress one success at the witness, and
    # never read the last response. Neither command can be retried.
    sync = Barrier(4, timeout=10)
    calls = [0]*4
    check(("msetnx", "mset", "delete")[(round_no-1)//groups % 3] == verb, "wrong cut round")
    target_call = (round_no-1)//(3*groups)*groups + (round_no-1) % groups + 1
    original = getattr(client, verb)

    def cut(*args):
        delete = verb == "delete"
        first = args[0] if delete else next(iter(args[0]))
        lane = owner(first, 4)
        calls[lane] += 1
        if calls[lane] < target_call:
            return original(*args)
        if lane == 3:
            fields = args if delete else [field for pair in args[0].items() for field in pair]
            payload = encode("DEL" if delete else verb.upper(), *fields)
            sync.wait()
            wire.sendall(payload)
            kill(proc)
            raise redis.ConnectionError("interrupted after send")
        ok = original(*args)
        check(ok == (7 if delete else 1), "unexpected command reply")
        sync.wait()
        if lane == 2:
            raise redis.ConnectionError("lost reply")
        return ok

    setattr(client, verb, cut)
    try:
        write(client, path, groups, round_no+1)
    except ValueError as exc:
        check(str(exc) == f"lost reply in round {round_no}, unresolved=2" and
              calls == [target_call]*4, "unexpected interruption")
    else:
        raise AssertionError("witness did not stop")


def drill(root, verb, step):
    certificates(root)
    images = {root / f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 1024*4096)
    opts = dict(limit=96, nvme_set=four_controllers(root), mtls=(HOST, root))
    ctx = ssl.create_default_context(cafile=str(root/"server-ca.crt"))
    ctx.load_cert_chain(root/"client.crt", root/"client.key")
    path = root/"ledger"
    with target(root, images, 0) as counters:
        with serve(4, "--initialize", *CONFIG, **opts) as (proc, client), \
                socket.create_connection((HOST, 6502), timeout=10) as raw, \
                ctx.wrap_socket(raw, server_hostname=HOST) as wire, wire.makefile("rb") as stream:
            wire.sendall(encode("AUTH", env["TOWER_PASSWORD"]))
            check(reply(stream) == b"+OK", "authentication failed")
            with redirect_stdout(sys.stderr):
                interrupt(client, proc, wire, path, verb, step)
        media = counters()["bytes_written"]
    # Rebuild the target and the server without initialization.
    with target(root, images, 1):
        with serve(4, *CONFIG, **opts) as (_, client):
            result = verify(client, path)
            generation = client.info()["commit_generations"]
    # The driver independently observed the suppressed success on lane 2.
    # Only lane 3 may have retained its prior group after the send.
    check(result["recorded"] == 4*step-2 and result["prior_owners"] in ([], [3])
          and generation >= 8 + result["recorded"] + result["applied"]
          and result["unresolved"] == 2 and result["checked"] == 224
          and all(v > 0 and v % 4096 == 0 for v in media), "group recovery")
    return dict(result, verb=verb, written=media, generations=generation)


if __name__ == "__main__":
    for phase, operation in enumerate(("msetnx", "mset", "delete")):
        with tempfile.TemporaryDirectory() as d:
            row = drill(Path(d), operation, (6+phase)*GROUPS+1)
            print(json.dumps(row, separators=(",", ":")), flush=True)
