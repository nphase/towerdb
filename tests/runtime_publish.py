# SPDX-License-Identifier: BUSL-1.1
"""Order a probe before an unrelated cold GET. Check the dependent pipeline after each SET."""
from contextlib import closing, ExitStack
import select
import signal
import sys
import time

from network import encode, reply
from reactor_group import info, shard
from spdk_group import connect, serve


def run(n):
    base = ["--cache-mib", "0", "--work-budgets", "--ring", "--async-reclaim", "--async-probes"]
    if n > 1:
        base += ["--rotate-accept", "--adaptive-wake"]
    prefix = "reactor_0_" if n > 1 else ""
    keys = [bytes(range(255)) + bytes([i]) for i in range(256)]
    key, other = [k for k in keys if shard(k, n) == 0][:2]
    prior, stable = b"a"*8192, bytes(range(256))*32
    # In a one-owner run the repeat order crosses runtimes.
    for arm, enabled in enumerate((False, True, True, False)):
        seastar = n == 1 and arm >= 2
        setup = [] if arm else ["--initialize"]
        if enabled:
            setup.append("--publish-during-gets")
        with serve(n, *setup, *base, seastar=seastar, startup=45) as (proc, admin), ExitStack() as stack:
            if not arm:
                assert admin.mset({key: prior, other: stable})
            assert admin.mget([key, other]) == [prior, stable]
            meta = admin.info()
            assert meta["publish_during_gets"] == enabled
            clients = [stack.enter_context(closing(connect())) for _ in range(2*n+1)]
            if n > 1:
                clients = [c for c in clients if info(c)[b"reactor_owner"] == 1]
            writer, reader = clients[:2]
            for i in range(4):
                value = bytes([arm, i, 0, n])*2048
                packet = encode("SET", key, value) + encode("GET", key)
                start = time.monotonic_ns()
                writer.socket.sendall(packet)
                # INFO can wait behind a pending SET. Check the actual
                # submission counters after both replies instead.
                # A maintenance tick can close the admission window. Keep
                # those attempts as well, even if neither read overlapped.
                time.sleep(.003)
                when = time.monotonic_ns()
                reader.socket.sendall(encode("GET", other))
                pending = {writer.socket: writer, reader.socket: reader}
                observed = {}
                while pending:
                    ready = select.select(list(pending), [], [], 10)[0]
                    assert ready
                    for sock in ready:
                        client = pending.pop(sock)
                        assert reply(client.stream) == (b"+OK" if client == writer else stable)
                        observed[sock] = time.monotonic_ns()-start
                assert reply(writer.stream) == value
                done = time.monotonic_ns()-start
                after = admin.info()
                def change(name):
                    return after.get(prefix+name, 0) - meta.get(prefix+name, 0)
                assert change("probe_reads") == change("async_commits") == 1
                active = change("gets_during_probe")
                advanced = change("overlap_publications")
                assert change("overlap_readers") == advanced and 0 <= advanced <= active <= 1
                assert enabled or not advanced
                print("PUBLISH", n, "seastar" if seastar else "native", arm, i, active, advanced,
                      when-start, observed[writer.socket], observed[reader.socket], done, flush=True)
                meta, prior = after, value
            assert meta[prefix+"gets_during_probe"] > 0
            assert (prefix+"overlap_publications" in meta) == enabled
            assert bool(meta.get(prefix+"overlap_publications", 0)) == enabled
            if n > 1:
                assert meta["reactor_forwarded"] >= 12
            proc.kill()
            assert proc.wait(10) == -signal.SIGKILL
    with serve(n, "--ring", startup=45) as (_, client):
        assert client.mget([key, other]) == [prior, stable]
        assert not client.info()["publish_during_gets"]
    print("PUBLISH_RECOVERED", n, 4, flush=True)


run(int(sys.argv[1]))
