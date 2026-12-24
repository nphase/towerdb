# SPDX-License-Identifier: BUSL-1.1
"""Hold a leader on the delayed SPDK target, then drain eight distinct SETs."""
from contextlib import ExitStack, closing
import os
from pathlib import Path
import secrets
import select
import signal
import sys
import time

from network import Client, encode, reply

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from runtime_trial import serve

sys.path.append("/opt/spdk/python")
from spdk.rpc.client import JSONRPCClient


env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
keys = [bytes([i]) * 256 for i in range(8)]
rpc = JSONRPCClient("/var/tmp/spdk.sock", timeout=3)


def written():
    # Read the backing device below the delay layer. INFO on the same
    # reactor would queue behind the very publication we want to cut.
    row, = rpc.call("bdev_get_iostat", {"name": "scratch"})["bdevs"]
    assert row["name"] == "scratch" and row["bytes_written"] % 4096 == 0
    return row["num_write_ops"], row["bytes_written"] // 4096


def trial(engine, combine, previous, cut=0):
    options = ["--group-sets", "8", "--ring"]
    if combine:
        options.append("--coalesce-sets")
    # One powered device across all trials. Each interruption must retain
    # the previous group or expose all eight replacements together.
    tag = bytes([combine, engine == "native", cut])
    values = [bytes([i]) + tag + bytes([i]) * 8188 for i in range(8)]
    with serve(engine, env, previous is None, options, killed=True) as (server, admin), ExitStack() as stack:
        if previous is None:
            assert admin.dbsize() == 0
        else:
            assert admin.mget(keys) == previous and previous != values
        peers = [stack.enter_context(closing(Client(6380))) for _ in range(10)]
        for peer in peers:
            assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
        leader, *group, fast = peers
        # Each target write waits 100 ms. No ordering assumption between
        # follower sockets. Each GET follows its own SET on the same lane.
        before_ops, before_pages = written()
        leader.socket.sendall(encode("SET", "prior", tag))
        time.sleep(.03)
        for peer, key, value in zip(group, keys, values):
            peer.socket.sendall(encode("SET", key, value) + encode("GET", key))
        assert fast("GET", "absent") is None
        assert not select.select([p.socket for p in peers[:-1]], [], [], 0)[0]
        assert reply(leader.stream) == b"+OK"
        start = time.monotonic_ns()
        assert not select.select([p.socket for p in group], [], [], 0)[0]
        if cut:
            # The acknowledged leader wrote one data page and one descriptor.
            # Stop after one or two 48 KiB data writes or after the descriptor
            # reaches the powered target, before the delayed completion.
            assert combine
            deadline = time.monotonic() + 2
            while written()[0] < before_ops + 2 + cut:
                assert time.monotonic() < deadline
                time.sleep(.001)
            assert not select.select([p.socket for p in group], [], [], 0)[0]
        else:
            for peer, value in zip(group, values):
                assert reply(peer.stream) == b"+OK" and reply(peer.stream) == value
            elapsed = time.monotonic_ns() - start
            info = admin.info()
            expected = dict(coalesce_sets=int(combine), async_commits=2, shared_commits=1,
                            joined_sets=7, largest_shared_commit=8, group_extents=8,
                            group_commands=2 if combine else 8, async_data_pages=25,
                            async_data_writes=9, reactor_queue_depth=0)
            assert all(info.get(k) == n for k, n in expected.items()), {k: info.get(k) for k in expected}
        server.send_signal(signal.SIGKILL)
        assert server.wait(10) == -signal.SIGKILL
        commands = cut if cut else expected["group_commands"] + 1
        pages = {1: 12, 2: 24}.get(cut, 25)
        assert written() == (before_ops + 2 + commands, before_pages + 2 + pages)
    other = "seastar" if engine == "native" else "native"
    with serve(other, env, False, ["--ring", "--cache-mib", "0"]) as (_, admin):
        recovered = previous if cut in (1, 2) else values
        assert admin.dbsize() == 9 and admin.get("prior") == tag
        assert admin.mget(keys) == recovered
    print(engine, "group_writes", commands, "pages", pages, "cut", cut,
          "drain_ns", elapsed if not cut else None, "reopened", other, "checked", 9, flush=True)
    return recovered


if __name__ == "__main__":
    prior = None
    for engine, combine in (("native", False), ("native", True), ("seastar", True), ("seastar", False)):
        prior = trial(engine, combine, prior)
    for engine in ("native", "seastar"):
        for cut in (1, 2, 3):
            prior = trial(engine, True, prior, cut)
