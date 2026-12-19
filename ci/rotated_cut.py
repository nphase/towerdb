# SPDX-License-Identifier: BUSL-1.1
"""Record maximum-size atomic updates through descriptor wrap on private NVMe/TCP sets."""
from contextlib import redirect_stdout
import json
from pathlib import Path
import re
import socket
import ssl
import subprocess
import sys
import tempfile
import uuid

from group_cut import CONFIG, HOST, certificates, check, encode, env, four_controllers, interrupt
from group_cut import kill, reply, serve, target, verify
import powercheck

LOGICAL = 16384
CLI = ["./towerctl", "verify-set"]
VERBS = ("msetnx", "mset", "delete")


def setup(root):
    certificates(root)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as f:
            f.truncate((LOGICAL+512)*4096)
    layout = four_controllers(root)
    layout.write_text(layout.read_text().replace("tcp ", "tcp-rotate512 ", 1))
    return images, dict(limit=1024, nvme_set=layout, mtls=(HOST, root))


def commits(opts):
    raw = subprocess.check_output([*CLI, opts["nvme_set"], "4", "1024"], timeout=45)
    lines = raw.splitlines()
    check(len(lines) == 4, "incomplete verification")
    result = []
    for o, line in enumerate(lines):
        match = re.fullmatch(rb"owner=(\d+) format=TOWERR02 generation=(\d+) pages=(\d+) indexed=(\d+)", line)
        check(match and int(match[1]) == o, "invalid owner or layout")
        result.append(int(match[2]))
    return result


def group(root, step):
    images, opts = setup(root)
    ctx = ssl.create_default_context(cafile=str(root/"server-ca.crt"))
    ctx.load_cert_chain(root/"client.crt", root/"client.key")
    ledger = root/"ledger"
    verb = VERBS[(step-1) % 3]
    with target(root, images, 0):
        with serve(4, "--initialize", *CONFIG, **opts) as (proc, client), \
                socket.create_connection((HOST, 6502), timeout=10) as raw, \
                ctx.wrap_socket(raw, server_hostname=HOST) as wire, wire.makefile("rb") as stream:
            wire.sendall(encode("AUTH", env["TOWER_PASSWORD"]))
            check(reply(stream) == b"+OK", "authentication failed")
            with redirect_stdout(sys.stderr):
                interrupt(client, proc, wire, ledger, verb, step, groups=1)
    with target(root, images, 1) as counters:
        generations = commits(opts)
        check(not any(counters()["bytes_written"]), "verification wrote to target")
        with serve(4, *CONFIG, **opts) as (_, client):
            result = verify(client, ledger)
            check(client.info()["commit_generations"] == sum(generations), "unexpected publication")
        check(not any(counters()["bytes_written"]), "reopen wrote to target")
    # Generation one initializes the log, generation two records the anchor.
    check(result["prior_owners"] in ([], [3]) and result["recorded"] == 4*step-2 and
          result["checked"] == 28 and result["unresolved"] == 2 and
          generations == [step+2-(o in result["prior_owners"]) for o in range(4)],
          "group ledger disagrees with durable generations")
    return dict(result, verb=verb, generations=generations)


def single(root):
    images, opts = setup(root)
    ledger = root/"ledger"
    with target(root, images, 0):
        with serve(4, "--initialize", *CONFIG, **opts) as (proc, client):
            with redirect_stdout(sys.stderr):
                powercheck.write(client, ledger, 512, 8192)
            kill(proc)
    with target(root, images, 1) as counters:
        generations = commits(opts)
        check(min(generations) > 512 and sum(generations) == 4+8192, "wrong SET generation")
        with serve(4, *CONFIG, **opts) as (_, client):
            with redirect_stdout(sys.stderr):
                powercheck.verify(client, ledger)
            check(client.dbsize() == 512, "unexpected size")
        check(not any(counters()["bytes_written"]), "witness changed media")
    return dict(verb="set", recorded=8192, checked=512, generations=generations)


if __name__ == "__main__":
    for generation in range(511, 515):
        with tempfile.TemporaryDirectory() as work:
            print(json.dumps(group(Path(work), generation-2), separators=(",", ":")), flush=True)
    with tempfile.TemporaryDirectory() as work:
        print(json.dumps(single(Path(work)), separators=(",", ":")), flush=True)
