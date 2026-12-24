# SPDX-License-Identifier: BUSL-1.1
"""Check 256-byte keys and 8 KiB overwrites across native and Seastar exits."""
from contextlib import closing, ExitStack
import json
import os
from pathlib import Path
import tempfile
import uuid

from durable_report import check
from follower_trial import follower_flags
from network import Client, encode, reply
from resume_capacity import env, kill, serve, target

CLIENTS, WAVES = 32, 8


def key(i):
    return i.to_bytes(8, "big") + bytes(range(248))


def value(i, version):
    return key(i) + version.to_bytes(4, "little") + bytes([i+version]) * (8192-260)


def run(root, seastar):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for disk in images:
        with disk.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 4096*4096)
    options = ["--initialize", "--ring", "--async-probes", "--work-budgets",
               "--read-depth", "3", "--group-sets", "8", *follower_flags("D")]
    with target(root, images, 0):
        with serve(1, *options, seastar=seastar, limit=512) as (proc, admin), ExitStack() as connections:
            clients = []
            for i in range(CLIENTS):
                check(admin.set(key(i), value(i, 0)), "initial insert")
                peer = connections.enter_context(closing(Client(6380)))
                check(peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK", "connection rejected")
                clients.append(peer)
            start = admin.info()
            check(start["read_depth"] == 3 and start["defer_follower_probes"] and
                  start["group_probes"] and not start["cache_mib"], "wrong writer configuration")
            for version in range(1, WAVES+1):
                requests = [encode("SET", key(i), value(i, version))+encode("GET", key(i))
                            for i in range(CLIENTS)]
                for client, packet in zip(clients, requests):
                    client.socket.sendall(packet)
                for i, client in enumerate(clients):
                    check(reply(client.stream) == b"+OK" and reply(client.stream) == value(i, version),
                          "acknowledgment or dependent GET mismatch")
            end = admin.info()
            fields = ("probe_reads", "deferred_follower_probes", "group_probe_reads",
                      "group_probe_joins", "joined_sets", "async_commits")
            delta = {k: end[k]-start[k] for k in fields}
            check(delta["async_commits"] == delta["probe_reads"] and
                  delta["group_probe_reads"] == delta["group_probe_joins"] == delta["joined_sets"] and
                  delta["joined_sets"] + delta["async_commits"] == CLIENTS*WAVES and
                  delta["deferred_follower_probes"] > 0 and not end["checkpoints"], "missing follower exercises")
            kill(proc)
    with target(root, images, 1) as counters:
        with serve(1, "--ring", seastar=not seastar, limit=512) as (proc, admin):
            check(not admin.info()["defer_follower_probes"] and admin.dbsize() == CLIENTS and
                  all(admin.get(key(i)) == value(i, WAVES) for i in range(CLIENTS)), "different cold state")
            kill(proc)
        check(not any(counters()["bytes_written"]), "unexpected recovery writes")
    return dict(writer="seastar" if seastar else "native", reader="native" if seastar else "seastar",
                overwrites=CLIENTS*WAVES, checked=CLIENTS, **delta)


if __name__ == "__main__":
    for engine in (False, True):
        with tempfile.TemporaryDirectory() as root:
            print(json.dumps(run(Path(root), engine), sort_keys=True), flush=True)
