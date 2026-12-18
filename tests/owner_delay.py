# SPDX-License-Identifier: BUSL-1.1
"""Run only with the isolated 100 ms SPDK read delay in ci/stall.sh."""
from contextlib import closing
import signal
import time

from network import encode, reply
from spdk_group import connect, serve, value
from owner_watch import clock_domain, recorder, snapshot

assert clock_domain() == clock_domain()
with recorder(1) as fd, serve(1, "--initialize", "--ring", limit=32, watch_fd=fd) as (p, db), \
        closing(connect()) as probe:
    assert db.set("test", value)
    origin = time.monotonic_ns()
    for stop in (False, True):
        probe.socket.sendall(encode("GET", "test"))
        if stop:
            time.sleep(.025)
            begin = time.monotonic_ns() - origin
            p.send_signal(signal.SIGSTOP)
            try:
                time.sleep(.150)
            finally:
                p.send_signal(signal.SIGCONT)
                resume = time.monotonic_ns() - origin
        assert reply(probe.stream) == value
    duration = time.monotonic_ns() - origin
    assert db.info()["async_gets"] == 2
    p.kill()
    assert p.wait(12) == -signal.SIGKILL
    record, = snapshot(fd, 1, origin, duration)
    print(record, flush=True)
    slow, stopped = [e for e in record["io"] if e[0] == "R"]
    assert slow[2]-slow[1] >= 99_000_000 and slow[3] > 10 and slow[5] < 90_000_000
    def overlap(a, b):
        return min(b, resume) - max(a, begin)
    assert overlap(stopped[4]-stopped[5], stopped[4]) > 130_000_000
    assert any(overlap(a, b) > 130_000_000 and cpu < (b-a)//4
               for _, a, b, cpu in record["phases"])
