# SPDX-License-Identifier: BUSL-1.1
"""Queue an overwrite and two dependent reads behind a slow device request."""
from contextlib import closing, ExitStack
from pathlib import Path
import select
import signal
import sys
import time

from network import encode, reply
from reactor_group import info, shard
from spdk_group import connect, serve
from group_probe_trial import capture_stopped


def run(n, scan=False, early=False):
    base = ["--cache-mib", "0", "--work-budgets", "--ring", "--async-reclaim", "--async-probes"]
    if n > 1:
        base += ["--rotate-accept", "--adaptive-wake"]
    keys = [bytes(range(255)) + bytes([i]) for i in range(256)]
    key, other = [k for k in keys if shard(k, n) == 0][:2]
    prior, stable = b"a"*8192, bytes(range(256))*32
    for i, enabled in enumerate((False, True, True, False)):
        seastar = n == 1 and i >= 2
        policy = ("probe-scan" if enabled else "probes") if scan else ("probes" if enabled else "queued")
        setup = [] if i else ["--initialize"]
        overlap = early and enabled
        if overlap:
            setup += ["--early-probes", "--publish-during-gets"]
        with serve(n, *setup, *base, "--resume-gets", policy, seastar=seastar,
                   startup=40) as (proc, admin), ExitStack() as stack:
            if not i:
                assert admin.mset({key: prior, other: stable})
            assert admin.mget([key, other]) == [prior, stable]
            meta = admin.info()
            assert meta["queued_probe_gets"] == (enabled or scan) and meta["queued_commit_gets"]
            assert meta["probe_scan"] == (enabled and scan)
            assert meta["early_probes"] == meta["publish_during_gets"] == overlap
            assert not meta["independent_gets"] and not meta["maintenance_gets"]
            prefix = "reactor_0_" if n > 1 else ""
            clients = [stack.enter_context(closing(connect())) for _ in range(4*n+1)]
            if n > 1:
                clients = [c for c in clients if info(c)[b"reactor_owner"] == 1]
            block, writer, safe, dependent = clients[:4]
            simultaneous = 0
            for attempt in range(4 if early else 1):
                value = bytes([i, attempt])*4096
                before = meta
                # A 120 ms target delay holds the prior GET open. Connections
                # reach the same owner in order, even across a reactor handoff.
                start = time.monotonic_ns()
                block.socket.sendall(encode("GET", key))
                if overlap:
                    # Send the overwrite before the next maintenance tick
                    # can close the early check window.
                    while admin.info()[prefix+"async_gets"] == meta[prefix+"async_gets"]:
                        assert time.monotonic_ns()-start < 5_000_000_000
                else:
                    time.sleep(.020)
                writer.socket.sendall(encode("SET", key, value) + encode("GET", key))
                time.sleep(.002 if overlap else .015)
                pair = [(safe, other), (dependent, key)]
                if scan:
                    pair.reverse()
                pair[0][0].socket.sendall(encode("GET", pair[0][1]))
                time.sleep(.015)
                pair[1][0].socket.sendall(encode("GET", pair[1][1]))
                assert not select.select([c.socket for c in (block, writer, safe, dependent)], [], [], 0)[0]
                assert reply(block.stream) == prior
                first = time.monotonic_ns()-start
                assert reply(safe.stream) == stable
                independent = time.monotonic_ns()-start
                assert reply(writer.stream) == b"+OK" and reply(writer.stream) == value
                assert reply(dependent.stream) == value
                done = time.monotonic_ns()-start
                meta = admin.info()

                def change(field):
                    return meta.get(prefix+field, 0) - before.get(prefix+field, 0)

                assert change("probe_reads") == 1
                active = change("gets_during_probe")
                resumed = change("ring_queued_probe_reads")
                started = change("early_probe_reads")
                published = change("overlap_publications")
                assert 0 <= started <= overlap and 0 <= resumed <= active <= enabled
                assert 0 <= published == change("overlap_readers") <= min(active, overlap)
                assert (prefix+"ring_queued_probe_gets" in meta) == (enabled or scan)
                assert (prefix+"ring_queued_probe_reads" in meta) == (enabled or scan)
                assert change("ring_queued_probe_gets") == resumed
                if overlap:
                    # A tick may close admission between any two sends.
                    # Require all three events on at least one update.
                    simultaneous += started and active and published
                else:
                    assert resumed == active == enabled
                for field in ("ring_probe_scan_gets", "ring_probe_scan_checks"):
                    assert (prefix+field in meta) == (enabled and scan)
                    assert change(field) == (enabled and scan)
                if n > 1:
                    assert meta["reactor_forwarded"] - before["reactor_forwarded"] >= 5
                label = "PROBE_EARLY" if early else "PROBE_SCAN" if scan else "PROBE_QUEUE"
                counts = (started, published, resumed) if early else ()
                print(label, n, "seastar" if seastar else "native", policy,
                      first, independent, done, active, *counts, flush=True)
                prior = value
            assert bool(simultaneous) == overlap
            if i == 3 and not early:
                name = "probe-scan" if scan else "probe-queue"
                path = Path("/out")/f"{name}-recovery-{n}"
                path.mkdir()
                capture_stopped(path, proc, n)
            else:
                proc.kill()
            assert proc.wait(10) == -signal.SIGKILL
    with serve(n, "--ring", startup=40) as (_, client):
        assert client.mget([key, other]) == [prior, stable]
        assert not client.info()["queued_probe_gets"]
    print("RECOVERED", n, 4, flush=True)


assert sys.argv[2:] in ([], ["--scan"], ["--early"])
run(int(sys.argv[1]), scan="--scan" in sys.argv, early="--early" in sys.argv)
