# SPDX-License-Identifier: BUSL-1.1
"""Force process loss after a bypassed GET or a grouped durable ACK on a disposable SPDK target."""
from contextlib import ExitStack, closing
import json
import select
import signal
import sys
import time

from network import encode, reply
from reactor_group import info, shard
from spdk_group import connect, serve


def run(n):
    keys = [bytes(range(255))+bytes([i]) for i in range(256)]
    keys = [k for k in keys if shard(k, n) == 0][:3]
    base = ["--cache-mib", "0", "--work-budgets", "--ring", "--async-reclaim", "--async-probes",
            "--resume-gets", "probe-scan", "--group-sets", "4", "--group-probes"]
    if n > 1:
        base += ["--rotate-accept", "--adaptive-wake"]
    prefix = "reactor_0_" if n > 1 else ""
    for i, ack in enumerate((True, False, False, True)):
        seastar = n == 1 and i in (1, 3)
        setup = [] if i else ["--initialize"]
        before = [bytes([i, j, 0, n])*2048 for j in range(3)]
        after = [bytes([i, j, 255, n])*2048 for j in range(2)] + [before[2]]
        with serve(n, *base, *setup, seastar=seastar, startup=45) as (proc, admin), ExitStack() as stack:
            assert admin.mset(dict(zip(keys, before, strict=True)))
            assert admin.mget(keys) == before
            meta = admin.info()
            assert meta["probe_scan"] and meta[prefix+"ring_probe_scan_gets"] == 0
            clients = [stack.enter_context(closing(connect())) for _ in range(5*n+1)]
            if n > 1:
                clients = [c for c in clients if info(c)[b"reactor_owner"] == 1]
            gate, leader, follower, dependent, safe = clients[:5]
            # The initial read lasts at least 120 ms. The 200 ms write
            # delay creates a window after the independent GET returns.
            start = time.monotonic_ns()
            gate.socket.sendall(encode("GET", keys[0]))
            for client, packet in ((leader, encode("SET", keys[0], after[0])),
                                   (follower, encode("SET", keys[1], after[1])),
                                   (dependent, encode("GET", keys[1])),
                                   (safe, encode("GET", keys[2]))):
                time.sleep(.012)
                client.socket.sendall(packet)
            assert not select.select([c.socket for c in clients[:5]], [], [], 0)[0]
            assert reply(gate.stream) == before[0] and reply(safe.stream) == before[2]
            read_ns = time.monotonic_ns()-start
            assert not select.select([c.socket for c in (leader, follower, dependent)], [], [], 0)[0]
            if ack:
                assert reply(leader.stream) == reply(follower.stream) == b"+OK"
                assert reply(dependent.stream) == after[1]
                info_after = admin.info()
                assert info_after[prefix+"ring_probe_scan_gets"] == 1
                assert info_after[prefix+"group_probe_joins"] == 1
            stop_ns = time.monotonic_ns()-start
            proc.kill()
            assert proc.wait(10) == -signal.SIGKILL
        # Leave the target powered. Reopen the same namespace without
        # probe scanning and verify every byte, including the stable key.
        other = n == 1 and not seastar
        with serve(n, "--ring", seastar=other, startup=45) as (_, recovered):
            got = recovered.mget(keys)
            assert got == after or (not ack and got == before)
            assert recovered.dbsize() == 3 and not recovered.info()["probe_scan"]
            print("SCAN_CUT", json.dumps(dict(owners=n, trial=i+1, seastar=seastar, reopen_seastar=other,
                  acked=2 if ack else 0, unresolved=0 if ack else 2, stable=True,
                  group="new" if got == after else "old", read_ns=read_ns, stop_ns=stop_ns,
                  checked=len(got)), sort_keys=True), flush=True)


run(int(sys.argv[1]))
