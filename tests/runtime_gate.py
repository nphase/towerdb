# SPDX-License-Identifier: BUSL-1.1
"""Check publication decisions with one extra writer and a delayed independent GET."""
from contextlib import closing, ExitStack
import json
import signal
import sys
import time

from network import encode, reply
from spdk_group import connect, serve


def payload(i, version):
    return bytes([i, version, 0, 255])*2048


keys = [bytes(range(255))+bytes([i]) for i in range(4)]
expected = [payload(i, 0) for i in range(4)]
options = ["--ring", "--work-budgets", "--read-depth", "3", "--group-sets", "4",
           "--async-probes", "--group-probes", "--defer-follower-probes", "--publish-during-gets"]
assert sys.argv[1:] in ([], ["--async-mget"])
options.extend(sys.argv[1:])
fields = ("async_commits", "probe_reads", "group_probe_joins", "gets_during_probe",
          "overlap_publications", "overlap_readers", "overlap_unchecked", "overlap_conflicts",
          "overlap_checked_prefix", "deferred_follower_probes")
for seastar in (False, True):
    init = [] if seastar else ["--initialize"]
    with serve(1, *init, *options, seastar=seastar, startup=45) as (proc, admin), ExitStack() as stack:
        if init:
            assert admin.mset(dict(zip(keys, expected, strict=True)))
        assert admin.mget(keys) == expected
        peers = [stack.enter_context(closing(connect())) for _ in keys]
        last = admin.info()
        assert last["read_depth"] == 3 and last["group_sets"] == 4 and not last["cache_mib"]
        assert last["async_mget"] == bool(sys.argv[1:])
        for i, n in enumerate([2, 3, 3, 2]*2):
            for j in range(n):
                expected[j] = payload(j, 1 + i + 8*seastar)
                peers[j].socket.sendall(encode("SET", keys[j], expected[j]))
            time.sleep(.003)
            peers[3].socket.sendall(encode("GET", keys[3]))
            for peer in peers[:n]:
                assert reply(peer.stream) == b"+OK"
            assert reply(peers[3].stream) == expected[3]
            now = admin.info()
            d = {k: now[k]-last[k] for k in fields}
            print("GATE", json.dumps(dict(seastar=seastar, writers=n, **d), sort_keys=True), flush=True)
            assert d["probe_reads"] == d["async_commits"] == n-1 and d["group_probe_joins"] == 1
            assert d["deferred_follower_probes"] == n-2 and not d["overlap_conflicts"]
            assert d["overlap_unchecked"] == d["overlap_checked_prefix"] <= n-2
            assert d["overlap_readers"] == d["overlap_publications"] <= 3-n
            assert d["overlap_publications"] + d["overlap_unchecked"] <= d["gets_during_probe"] <= 1
            last = now
        assert last["overlap_checked_prefix"] > 0 and last["overlap_publications"] > 0
        proc.kill()
        assert proc.wait(10) == -signal.SIGKILL
with serve(1, "--ring", startup=45) as (_, admin):
    assert admin.mget(keys) == expected and admin.dbsize() == 4
    assert not admin.info()["publish_during_gets"]
print("GATE_RECOVERED", 2, 4, flush=True)
