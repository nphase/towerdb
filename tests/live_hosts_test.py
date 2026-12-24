# SPDX-License-Identifier: BUSL-1.1
"""Validate the peer exchange without requiring an SPDK target or host sockets."""
from io import BytesIO
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"ci"))
import live_hosts as hosts
from resume_capacity import kill, stop_after_failure


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted inconsistent peer evidence")


class Link(BytesIO):
    sendall = BytesIO.write


def wire(*messages):
    link = Link()
    for m in messages:
        hosts.send(link, m)
    link.seek(0)
    return link


reject(hosts.receive, BytesIO(b""))
reject(hosts.receive, BytesIO(hosts.FRAMES.pack(2)+b"x"), 2)
reject(hosts.receive, BytesIO(hosts.FRAMES.pack(3)), 2)
reject(hosts.send, Link(), b"xxx", 2)
reject(hosts.address, "127.0.0.1", False)
reject(hosts.address, "192.0.2.1", False)
hosts.address("10.0.0.2", False)
args = SimpleNamespace(fixture="pilot", window=[6, 11], order="GF", loopback=False,
                       host="10.0.0.2", certs=Path("test"), even_pairs=False, capture_target=False, capture_cpu=False)
plan = hosts.schedule(args)
for order in ("GTTGTGGT", "TGGTGTTG"):
    assert hosts.schedule(SimpleNamespace(**dict(vars(args), order=order, even_pairs=True)))["even_pairs"]
reject(hosts.schedule, SimpleNamespace(**dict(vars(args), order="GTTG", even_pairs=True)))
reject(hosts.schedule, SimpleNamespace(**dict(vars(args), window=[11, 6])))
reject(hosts.schedule, SimpleNamespace(**dict(vars(args), even_pairs=True)))
hello = dict(plan=plan, client="a"*64, salt="1"*64, topology=[[i, 0, i//2] for i in range(8)])


def handshake(greeting, *messages):
    with patch.object(hosts, "session", return_value=(Link(), wire(greeting, *messages))), \
            patch.object(hosts.wire_hosts, "marker", return_value=bytes.fromhex("b"*64)):
        return hosts.Peer(args, None)


reject(handshake, dict(hello, client="b"*64))
reject(handshake, dict(hello, plan=dict(plan, order="FG")))
reject(handshake, dict(hello, plan=dict(plan, capture_cpu=True)))
reject(handshake, dict(hello, plan=dict(plan, capture_cpu=2)))
reject(handshake, dict(hello, salt=""))
assert handshake(hello).cpus == [2, 4, 6]
state = SimpleNamespace(done=16000, count=16000, seed=bytes(32), step=3)
written = [4, 8, 12, 16]
message = dict(trial="1-G", status=0, recorded=True, observation=dict(written=written, start_ns=42), digest="x")
result = dict(pinned_cpus=[2, 4, 6], digest="x", capture_stages=True, preparation={}, start_ns=42,
              seconds=16, live=dict(rate=3000, read_seconds=4), capture=dict(first=6, last=11))


def issue(folder, *messages):
    peer = handshake(hello, *messages)
    with patch.object(hosts.live_churn, "inspect", return_value=result):
        return peer.issue(folder, state, lambda: dict(bytes_written=written), True)


with TemporaryDirectory() as tmp:
    def fresh(name="1-G"):
        path = Path(tmp)/str(len(list(Path(tmp).iterdir())))/name
        path.mkdir(parents=True)
        return path

    via = fresh()
    got, sample = issue(via, "counters", message, b"log", b"trace")
    assert got["client_cpus"] == [2, 4, 6] and sample["written"] == written
    assert (via/"stream.txt.capture").read_bytes() == b"trace"
    with patch.object(args, "capture_cpu", 2), patch.dict(plan, capture_cpu=2):
        with patch.dict(result["capture"], worker_cpu={}):
            reject(issue, fresh(), "counters", message, b"log", b"trace")
            with patch.dict(result["capture"], attempt_cpu={}):
                issue(fresh(), "counters", message, b"log", b"trace")
    priority = dict(message, trial="1-T")
    reject(issue, fresh("1-T"), "counters", priority, b"log", b"trace")
    with patch.dict(result, due_sends={}):
        reject(issue, fresh(), "counters", message, b"log", b"trace")
        issue(fresh("1-T"), "counters", priority, b"log", b"trace")
    reject(issue, fresh(), message, b"log", b"trace")
    reject(issue, fresh(), "counters", dict(message, observation=dict(written=[7]*4)), b"log", b"trace")
    reject(issue, fresh(), "counters", dict(message, recorded=False), b"log")
    reject(issue, fresh(), "counters", dict(message, digest="y"), b"log", b"trace")
    # Keep the sealed partial stream and error so verify-cut can run on
    # the original server even if the peer never sampled the controller.
    failed = fresh()
    try:
        issue(failed, dict(trial="1-G", status=1), b"cut", b"")
    except subprocess.CalledProcessError as err:
        assert err.returncode == 1 and (failed/"stream.txt").read_bytes() == b"cut"
    else:
        raise AssertionError("peer failure was not propagated")

# A late SIGKILL confirmation can coincide with a sealed client failure.
# Reap only that process. A second timeout or unexpected status must
# prevent reattachment, and an ordinary timeout must still fail.

failed = subprocess.CalledProcessError(1, "live_churn.py", stderr=b"interrupted stream sealed for verify-cut")
expired = subprocess.TimeoutExpired("test target", 15)


def process(*results):
    p = Mock()
    p.poll.return_value = None
    p.wait.side_effect = results
    return p


p = process(expired, -signal.SIGKILL)
stop_after_failure(p, failed)
assert p.kill.call_count == 1 and [c.args for c in p.wait.call_args_list] == [(15,), (120,)]
assert len(failed.__notes__) == 1
reject(stop_after_failure, process(expired, 0), failed)
for fn, args in ((kill, (process(expired),)), (stop_after_failure, (process(expired, expired), failed))):
    try:
        fn(*args)
    except subprocess.TimeoutExpired:
        pass
    else:
        raise AssertionError("ignored unconfirmed shutdown")
