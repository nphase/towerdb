# SPDX-License-Identifier: BUSL-1.1
"""Only run on the private RAM target started by ci/stall.sh target-cal."""
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import sys
import time

from network import encode, reply
from spdk_group import connect, serve, value
from owner_watch import recorder, snapshot
from target_watch import mark_origin

folder, pid = Path(sys.argv[1]), int(sys.argv[2])
assert Path(f"/proc/{pid}/exe").resolve().name == "tower_target"
assert folder.name == "progress-cal-targetwatch" and os.sched_getaffinity(pid) == {1}
with recorder(1) as fd, serve(1, "--initialize", "--ring", limit=32, watch_fd=fd) as (p, db), \
        closing(connect()) as probe:
    assert db.set("test", value)
    origin = time.monotonic_ns()
    probe.socket.sendall(encode("GET", "test"))
    assert reply(probe.stream) == value
    probe.socket.sendall(encode("GET", "test"))
    time.sleep(.025)
    begin = time.monotonic_ns() - origin
    # Only the disposable target pauses. TowerDB keeps servicing the queue.
    try:
        os.kill(pid, signal.SIGSTOP)
        time.sleep(.150)
    finally:
        os.kill(pid, signal.SIGCONT)
    resume = time.monotonic_ns() - origin
    assert reply(probe.stream) == value
    duration = time.monotonic_ns() - origin
    assert db.info()["async_gets"] == 2
    p.kill()
    assert p.wait(12) == -signal.SIGKILL
    mark_origin(origin)
    row = dict(stop=begin, resume=resume, duration=duration, owner_watch=snapshot(fd, 1, origin, duration))
    (folder/"before-target-stop").write_text(json.dumps(row))
