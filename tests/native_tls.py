# SPDX-License-Identifier: BUSL-1.1
"""Use a fresh PKI, loopback and disposable shard files only."""
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time

from network import encode, free_port, reply
from reactor_group import shard
from tls import benchmark, certificates, check

HOST = "127.0.0.1"
PASSWORD = secrets.token_hex(24)
KEYS = [next(bytes([n]) * 256 for n in range(256) if shard(bytes([n]) * 256) == i)
        for i in range(2)]
VALUES = [bytes(range(256)) * 32, bytes(reversed(range(256))) * 32]


def environment(root):
    return dict(os.environ, TOWER_PASSWORD=PASSWORD, TOWER_SERVER_PEM=str(root/"server.pem"),
                TOWER_CLIENT_CA=str(root/"client-ca.crt"))


def invalid(root):
    bind = ["--mtls-bind", HOST]
    for options in (["--reply-slots"], ["--reactor", "--reply-slots"],
                    ["--early-replies"], ["--reactor", "--early-replies"],
                    ["--trace-reply-pass", "control"], ["--reactor", "--trace-reply-pass", "send"],
                    ["--reactor", "--shards", "2", "--trace-reply-pass", "unknown"],
                    ["--reactor", "--shards", "2", "--trace-reply-pass", "scan", "--early-replies"],
                    ["--reactor", "--shards", "2", "--trace-reply-pass", "scan", "--trace-reply-pass", "send"],
                    ["--mtls-pending", "1"], ["--profile-handshakes"],
                    [*bind, "--mtls-pending", "0"], [*bind, "--mtls-pending", "513"],
                    [*bind, "--mtls-pending", "1", "--mtls-pending", "2"]):
        result = subprocess.run([sys.argv[1], "--file", root/"invalid", *options],
                                env=environment(root), capture_output=True, timeout=5)
        assert result.returncode == 1 and not list(root.glob("invalid.*"))
    # Reject configuration errors before touching a fresh data directory.
    mismatch = root/"mismatch.pem"
    mismatch.write_bytes((root/"server.crt").read_bytes() + (root/"client.key").read_bytes())
    for address, overrides, reason in [
            ("0.0.0.0", {}, "private IPv4"), ("192.0.2.1", {}, "private IPv4"),
            ("172.32.0.1", {}, "private IPv4"), ("localhost", {}, "expects an IPv4"),
            ("", {}, "specify one"), (HOST, {"TOWER_PASSWORD": ""}, "requires"),
            (HOST, {"TOWER_SERVER_PEM": ""}, "requires"), (HOST, {"TOWER_CLIENT_CA": ""}, "requires"),
            (HOST, {"TOWER_CLIENT_CA": str(root/"missing")}, "credentials"),
            (HOST, {"TOWER_SERVER_PEM": str(mismatch)}, "credentials")]:
        result = subprocess.run([sys.argv[1], "--file", root/"invalid", "--port", str(free_port()),
                                 "--mtls-bind", address], env=dict(environment(root), **overrides),
                                capture_output=True, timeout=5, text=True)
        assert result.returncode == 1 and reason in result.stderr, result.stderr
        assert PASSWORD not in result.stdout + result.stderr and not list(root.glob("invalid.*"))


@contextmanager
def serve(root, owners, *options, shutdown=10, prefix="store"):
    port = free_port()
    extra = ["--reactor", "--shards", str(owners)] if owners else []
    if owners > 1:
        extra += ["--rotate-accept", "--adaptive-wake"]
    args = [sys.argv[1], "--file", root/f"{prefix}-{owners}", "--pages", "4096", "--keys", "1024",
            "--mtls-bind", HOST, "--port", str(port), *extra, *options]
    proc = subprocess.Popen(args, env=environment(root), stdout=subprocess.PIPE)
    try:
        assert f"ready mtls://{HOST}:{port} ".encode() in proc.stdout.readline()
        yield port, proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            assert proc.wait(shutdown) == 0
        else:
            assert proc.returncode == -signal.SIGKILL
        assert PASSWORD.encode() not in proc.stdout.read()
        proc.stdout.close()


def context(root, name="client"):
    ctx = ssl.create_default_context(cafile=root/"server-ca.crt")
    if name:
        ctx.load_cert_chain(root/f"{name}.crt", root/f"{name}.key")
    return ctx


@contextmanager
def connect(ctx, port, *, small=False):
    with socket.socket() as raw:
        raw.settimeout(10)
        if small:
            raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        raw.connect((HOST, port))
        with ctx.wrap_socket(raw, server_hostname=HOST, suppress_ragged_eofs=False) as tls:
            with tls.makefile("rb") as stream:
                yield tls, stream


def unauthorized(root, port):
    packet = encode("AUTH", PASSWORD) + encode("SET", KEYS[0], b"forbidden")
    with socket.create_connection((HOST, port), timeout=3) as raw:
        try:
            raw.sendall(packet)
            assert not raw.recv(64).startswith(b"+OK")
        except ConnectionResetError:
            pass
    for name in (None, "untrusted", "client"):
        ctx = context(root, name)
        if name == "client":
            ctx.maximum_version = ssl.TLSVersion.TLSv1_2
        try:
            with connect(ctx, port) as (tls, stream):
                tls.sendall(packet)
                assert not stream.read(1)
        except (ssl.SSLError, ConnectionResetError, BrokenPipeError):
            pass
    with connect(context(root), port) as (tls, stream):
        assert tls.version() == "TLSv1.3"
        tls.sendall(encode("AUTH", "0" * len(PASSWORD)) + encode("SET", KEYS[0], b"forbidden") +
                    encode("AUTH", "default", PASSWORD) + encode("DBSIZE"))
        assert reply(stream).startswith(b"-WRONGPASS") and reply(stream).startswith(b"-NOAUTH")
        assert reply(stream) == b"+OK" and reply(stream) == b":0"


def authenticate(tls, stream):
    tls.sendall(encode("AUTH", PASSWORD) + encode("INFO"))
    assert reply(stream) == b"+OK"
    assert b"native_mtls:1" in reply(stream).splitlines()


def pipeline(ctx, port):
    with connect(ctx, port) as (tls, stream):
        authenticate(tls, stream)
        # One frame spans TLS records. The same record also begins the
        # next frame, which goes to another owner in the group case.
        requests = b"".join(encode("SET", k, v) for k, v in zip(KEYS, VALUES))
        for a, b in zip((0, 1, 21, 8500), (1, 21, 8500, len(requests))):
            tls.sendall(requests[a:b])
        tls.sendall(b"".join(encode("GET", k) for k in KEYS) + encode("QUIT"))
        assert [reply(stream) for _ in range(5)] == [b"+OK", b"+OK", *VALUES, b"+OK"]
        assert stream.read(1) == b""  # Requires an orderly TLS close.


def backpressure(ctx, port):
    # Make the response much larger than the socket buffers. Check every
    # retry byte and the ordering of the pipeline's trailing command.
    with connect(ctx, port, small=True) as (slow, stream):
        authenticate(slow, stream)
        # Keep the request small enough to fit in the input buffer even if
        # the server stops reading while its first large reply is blocked.
        slow.sendall(encode("SET", b"s", VALUES[0]))
        assert reply(stream) == b"+OK"
        count = 48
        slow.sendall(encode("MGET", *([b"s"] * 32)) * count + encode("PING"))
        time.sleep(.1)
        with connect(ctx, port) as (other, reader):
            authenticate(other, reader)
            other.sendall(encode("GET", KEYS[1]))
            assert reply(reader) == VALUES[1]
        for _ in range(count):
            assert reply(stream) == [VALUES[0]] * 32
        assert reply(stream) == b"+PONG"


def deadlines(ctx, port):
    with socket.create_connection((HOST, port), timeout=9) as raw, connect(ctx, port) as (idle, stream):
        raw.sendall(b"\x16\x03")  # Partial handshake.
        idle.sendall(encode("PING"))
        assert reply(stream).startswith(b"-NOAUTH")
        pipeline(ctx, port)
        try:
            assert not raw.recv(1)
        except ConnectionResetError:
            pass
        try:
            assert not stream.read(1)
        except (ssl.SSLEOFError, ConnectionResetError):
            pass


def wait_stats(active, stream, **expected):
    end = time.monotonic() + 3
    while True:
        active.sendall(encode("INFO"))
        fields = dict(line.split(b":", 1) for line in reply(stream).splitlines()
                      if line.startswith((b"mtls_", b"connected_clients:")))
        data = {k.decode(): int(v) for k, v in fields.items()}
        if all(data[k] == v for k, v in expected.items()):
            return data
        assert time.monotonic() < end, (data, expected)
        time.sleep(.005)


def admission(root, owners, *options):
    ctx = context(root)
    with serve(root, owners, "--mtls-pending", "1", "--profile-handshakes", *options) as (port, _), \
            connect(ctx, port) as (active, stream):
        authenticate(active, stream)

        def stats(**expected):
            return wait_stats(active, stream, **expected)

        def refused():
            try:
                with connect(ctx, port) as (conn, rd):
                    conn.sendall(encode("AUTH", PASSWORD))
                    assert not rd.read(1)
            except (ssl.SSLError, ConnectionResetError, BrokenPipeError):
                return

        stats(mtls_pending_limit=1, mtls_pending=0, mtls_authenticated=1)
        # A partial TLS frame occupies the shared slot on one owner.
        with socket.create_connection((HOST, port), timeout=3) as raw:
            raw.sendall(b"\x16\x03")
            stats(mtls_pending=1)
            refused()
            stats(mtls_pending=1, mtls_limit_refused=1, connected_clients=2)
            active.sendall(encode("SET", KEYS[0], VALUES[0]) + encode("GET", KEYS[0]))
            assert reply(stream) == b"+OK" and reply(stream) == VALUES[0]
        stats(mtls_abandoned=1, mtls_pending=0)
        # A completed handshake still needs AUTH. Failure holds the slot.
        with connect(ctx, port) as (joining, rd):
            joining.sendall(encode("AUTH", "wrong"))
            assert reply(rd).startswith(b"-WRONGPASS")
            refused()
            stats(mtls_pending=1, mtls_limit_refused=2)
            authenticate(joining, rd)
            authenticate(joining, rd)
            stats(mtls_pending=0, mtls_authenticated=2)
            with connect(ctx, port) as (third, other):
                authenticate(third, other)
                info = stats(mtls_pending=0, mtls_authenticated=3, mtls_handshakes=3, connected_clients=3)
                assert info["mtls_handshake_calls"] >= 3
                assert min(info["mtls_handshake_cpu_ns"], info["mtls_auth_ns"]) > 0
        stats(mtls_pending=0, connected_clients=1, mtls_limit_refused=2, mtls_abandoned=1)
        # Repeated refusals must not leak capacity in the group counter.
        # Rotate the listener so the limit is exercised on different owners.
        with ExitStack() as stack:
            for _ in range(12):
                stack.enter_context(socket.create_connection((HOST, port), timeout=3))
            stats(mtls_pending=1, connected_clients=2, mtls_limit_refused=13)
        stats(mtls_pending=0, connected_clients=1, mtls_abandoned=2)
        with connect(ctx, port) as (again, reader):
            authenticate(again, reader)
            final = stats(mtls_pending=0, mtls_authenticated=4)
            if options:
                assert final["mtls_handshake_cpu"] == int(options[-1])
                assert final["mtls_submitted"] == 6 and final["mtls_handoffs"] == 4
            else:
                assert "mtls_submitted" not in final
        print("verified shared pending limit and release", owners, flush=True)


def exercise(root, owners, *options):
    ctx = context(root)
    with serve(root, owners, *options) as (port, proc):
        unauthorized(root, port)
        if owners == 1:
            deadlines(ctx, port)
        pipeline(ctx, port)
        backpressure(ctx, port)
        proc.kill()
        assert proc.wait(10) == -signal.SIGKILL
    with serve(root, owners, *options) as (port, _), connect(ctx, port) as (tls, stream):
        authenticate(tls, stream)
        tls.sendall(encode("INFO"))
        restored = reply(stream).splitlines()
        assert b"mtls_pending_limit:512" in restored and b"mtls_pending:0" in restored
        assert b"mtls_authenticated:1" in restored
        assert not any(line.startswith(b"mtls_handshake_cpu_ns:") for line in restored)
        tls.sendall(b"".join(encode("GET", k) for k in KEYS))
        assert [reply(stream), reply(stream)] == VALUES
    print("verified native TLS admission, pipelining, slow reader and recovery", owners, flush=True)


def early_delivery(root, slots=False, mode=None):
    ctx = context(root)
    prefix = "ready-slot" if slots else "ready"
    prefix += mode or ""
    flags = ["--trace-reply-pass", mode] if mode else ["--early-replies"]
    with serve(root, 2, *flags, "--durability", "durable",
               *(["--reply-slots"] if slots else []), prefix=prefix) as (port, proc):
        pipeline(ctx, port)
        backpressure(ctx, port)
        # Queue enough single-value replies to exceed a slow reader's
        # receive buffer. Each individual reply fits the early send cap.
        with connect(ctx, port, small=True) as (slow, reader):
            authenticate(slow, reader)
            slow.sendall(encode("INFO"))
            stats = dict(line.split(b":", 1) for line in reply(reader).splitlines() if b":" in line)
            remote = 1-int(stats[b"reactor_owner"])
            k = next(bytes([j]) for j in range(256) if shard(bytes([j])) == remote)
            slow.sendall(encode("SET", k, VALUES[remote]))
            assert reply(reader) == b"+OK"
            slow.sendall(encode("GET", k)*768+encode("PING"))
            time.sleep(.1)
            for _ in range(768):
                assert reply(reader) == VALUES[remote]
            assert reply(reader) == b"+PONG"
        # More than sixteen connections per owner, interleaving a local
        # lookup, a remote lookup, a protocol command and a large array.
        with ExitStack() as stack:
            clients = [stack.enter_context(connect(ctx, port)) for _ in range(36)]
            for sock, reader in clients:
                authenticate(sock, reader)
            packet = (encode("GET", KEYS[0])+encode("GET", KEYS[1])+encode("PING")+
                      encode("MGET", KEYS[1], KEYS[1]))
            for _ in range(3):
                for sock, _ in clients:
                    sock.sendall(packet*8)
                for _, reader in reversed(clients):
                    for _ in range(8):
                        assert [reply(reader) for _ in range(4)] == [*VALUES, b"+PONG", [VALUES[1]]*2]
            sock, reader = clients[0]
            sock.sendall(encode("INFO"))
            stats = dict(line.split(b":", 1) for line in reply(reader).splitlines() if b":" in line)
            early = mode in (None, "send")
            assert int(stats[b"early_replies"]) == early
            assert int(stats[b"reply_slots"]) == slots
            if slots:
                assert sum(int(stats[f"reactor_{i}_reply_slots".encode()]) for i in range(2)) >= 37
            if mode:
                assert int(stats[b"trace_reply_pass"]) == ("control", "scan", "collect", "send").index(mode)+1
                for i in range(2):
                    def metric(k):
                        return int(stats[f"reactor_{i}_reply_{k}".encode()])
                    ready = metric("local") + metric("remote")
                    assert metric("turns") > 0 and metric("depth") <= 256 and metric("failed") == 0
                    assert metric("remote") <= metric("checks") <= metric("visits") <= 16*metric("turns")
                    assert ready <= min(4*metric("turns"), metric("visits"))
                    assert metric("send_ns") <= metric("ready_ns") <= metric("pass_ns")
                    assert metric("sends") == (ready if early else 0)
                    assert (metric("visits") == 0) == (mode == "control")
                    if not early:
                        assert not metric("send_ns") and not metric("partial")
                    if mode == "scan":
                        assert metric("deferred") == 0
            else:
                assert b"trace_reply_pass" not in stats
            for i in range(2):
                key = f"reactor_{i}_early_failed".encode()
                assert (key in stats) == early and not int(stats.get(key, 0))
            sent = sum(int(stats.get(f"reactor_{i}_early_forwarded".encode(), 0)) for i in range(2))
        proc.kill()
        assert proc.wait(10) == -signal.SIGKILL
    with serve(root, 2, "--durability", "durable", prefix=prefix) as (port, _), connect(ctx, port) as (s, f):
        authenticate(s, f)
        s.sendall(encode("INFO")+b"".join(encode("GET", k) for k in KEYS))
        status = reply(f).splitlines()
        assert b"early_replies:0" in status and b"reply_slots:0" in status
        assert not any(line.startswith(b"trace_reply_pass:") for line in status)
        assert [reply(f) for _ in KEYS] == VALUES
    print("verified TLS pre-poll reply order and cold restart", mode, slots, "early forwarded", sent, flush=True)


def handshakes(root):
    cpus = sorted(os.sched_getaffinity(0))
    cpu = str(cpus[0])
    worker = ["--handshake-cpu", cpu]
    reactor = ["--reactor", "--mtls-bind", HOST]
    root.mkdir()
    certificates(root)
    invalid = [["--reactor", *worker], ["--mtls-bind", HOST, *worker], [*reactor, *worker, *worker],
               [*reactor, "--handshake-cpu", "1024"], [*reactor, "--handshake-cpu", "-1"]]
    if len(cpus) <= 64:
        invalid.append([*reactor, *worker, "--shards", str(len(cpus))])
    for args in invalid:
        result = subprocess.run([sys.argv[1], "--file", root/"invalid", "--port", str(free_port()), *args],
                                env=environment(root), capture_output=True, timeout=5)
        assert result.returncode == 1 and not list(root.glob("invalid.*"))
    if len(cpus) < 2:
        return
    for owners in range(1, min(3, len(cpus))):
        exercise(root, owners, *worker)
        admission(root, owners, *worker)
    # A worker must multiplex silent peers, retain the original socket owner
    # and release queued descriptors during shutdown without waiting for input.
    owners = min(2, len(cpus)-1)
    ctx = context(root)
    with ExitStack() as peers, serve(root, owners, *worker, shutdown=3) as (port, proc):
        for _ in range(24):
            peers.enter_context(socket.create_connection((HOST, port), timeout=3)).sendall(b"\x16\x03")
        with connect(ctx, port) as (tls, stream):
            tls.sendall(encode("AUTH", PASSWORD) + encode("INFO") + encode("PING"))
            assert reply(stream) == b"+OK"
            stats = dict(line.split(b":", 1) for line in reply(stream).splitlines() if b":" in line)
            assert reply(stream) == b"+PONG"
            assert stats[b"mtls_pending"] == b"24" and stats[b"mtls_submitted"] == b"25"
            assert stats[b"mtls_handoffs"] == stats[b"mtls_authenticated"] == b"1"
            if owners > 1:
                assert [int(stats[f"reactor_{i}_cpu".encode()]) for i in range(owners)] == cpus[1:3]
            masks = [os.sched_getaffinity(int(t.name)) for t in Path(f"/proc/{proc.pid}/task").iterdir()]
            assert masks.count({cpus[0]}) == 1
    print("verified isolated handshake CPU, multiplexing and shutdown", flush=True)


def client_limit(root):
    import resource
    cpus = sorted(os.sched_getaffinity(0))
    soft = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    if len(cpus) < 2 or (soft != resource.RLIM_INFINITY and soft < 1024):
        print("need two allowed CPUs and a descriptor limit of at least 1024")
        sys.exit(77)
    ctx = context(root)
    for owners in sorted({1, min(4, len(cpus)-1)}):
        with serve(root, owners, "--handshake-cpu", str(cpus[0])) as (port, _), \
                connect(ctx, port) as (active, stream):
            authenticate(active, stream)

            def observe(count):
                return wait_stats(active, stream, mtls_pending=count, connected_clients=count+1)

            for cycle in range(3):
                with ExitStack() as peers:
                    # The authenticated observer occupies the last global
                    # slot but no pending slot. Pace the connect backlog.
                    for i in range(1, 512):
                        s = peers.enter_context(socket.create_connection((HOST, port), timeout=3))
                        s.sendall(b"\x16\x03")
                        if i % 32 == 0:
                            observe(i)
                    full = observe(511)
                    assert full["mtls_submitted"] == 512 * (cycle + 1)
                    for _ in range(16):
                        with socket.create_connection((HOST, port), timeout=3) as raw:
                            try:
                                assert raw.recv(1) == b""
                            except ConnectionResetError:
                                pass
                    active.sendall(encode("SET", KEYS[0], VALUES[0]) + encode("GET", KEYS[0]))
                    assert [reply(stream), reply(stream)] == [b"+OK", VALUES[0]]
                    assert observe(511) == full
                assert observe(0)["mtls_abandoned"] == 511 * (cycle + 1)
                with connect(ctx, port) as (new, reader):
                    authenticate(new, reader)
                after = observe(0)
                assert after["mtls_handoffs"] == after["mtls_authenticated"] == cycle + 2
                assert after["mtls_handshakes"] == cycle + 2 and after["mtls_limit_refused"] == 0
            print("verified global client limit and reuse", owners, flush=True)


def live_churn(root, owners, latency):
    from contextlib import closing
    import redis
    import sqlite3
    tools = Path(__file__).resolve().parents[1] / "tools"
    journal, log = root/"live.db", root/"timing"
    native = ["--native-verifier", Path(latency).resolve().with_name("live_verify")]
    paired = [*native, "--paired-pttl"]
    first, count = 100_000_000_000 - 120, 120

    def execute(tool, *args, fail=False):
        result = subprocess.run([sys.executable, "-B", tools/tool, *args], env=environment(root),
                                capture_output=True, timeout=30)
        assert PASSWORD.encode() not in result.stdout + result.stderr
        if fail:
            assert result.returncode and not result.stdout
            return result.stderr
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    def compare(action, *args):
        report = execute("live_churn.py", action, *args)
        for flags in (native, paired):
            fast = execute("live_churn.py", action, *args, *flags)
            assert fast["recovery_scan_ns"] > 0
            assert fast == dict(report, recovery_scan_ns=fast["recovery_scan_ns"])
        return report

    def pause_workers(log, cmd):
        """Only this test client and its latency child run in this process group."""
        with subprocess.Popen(cmd, env=environment(root), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              start_new_session=True) as group:
            deadline = time.monotonic()+15
            while group.poll() is None and time.monotonic() < deadline:
                if log.exists() and b"WINDOW second=1 " in log.read_bytes():
                    break
                time.sleep(.005)
            assert group.poll() is None and time.monotonic() < deadline
            # The first mixed second has completed. Pause inside the
            # two read-only seconds, with the server still running.
            time.sleep(.35)
            os.killpg(group.pid, signal.SIGSTOP)
            try:
                start = time.monotonic_ns()
                time.sleep(.1)
                end = time.monotonic_ns()
            finally:
                os.killpg(group.pid, signal.SIGCONT)
            out, err = group.communicate(timeout=20)
            assert PASSWORD.encode() not in out+err and group.returncode == 0, err
        result = json.loads(out)
        # Only on Linux, where both clocks use CLOCK_MONOTONIC. Require
        # an independently timed overlap on each of the two pollers.
        import struct
        trace = result["capture"]
        start -= result["start_ns"]
        end -= result["start_ns"]
        raw = log.with_name(log.name + ".capture").read_bytes()
        scores = [0, 0]
        for i in range(trace["rows"]):
            slot, = struct.unpack_from("<q", raw, i*128)
            a, b = struct.unpack_from("<2q", raw, i*128+112)
            cpu, = struct.unpack_from("<q", raw, trace["rows"]*128+i*8)
            if cpu >= 0:
                covered = min(b, end) - max(a, start)
                scores[slot%2] = max(scores[slot%2], covered-cpu)
        assert min(scores) >= 50_000_000, scores
        print("paused polling threads, minimum off-CPU ns", *scores, flush=True)
        return result

    # Reserve a separate database for a streaming wear trial. The
    # ordinary verifier can also check a subset on shared test fixtures.
    with serve(root, owners, "--durability", "durable", prefix="stream") as (port, _):
        stream = root/"exact-stream"
        with stream.open("x") as output:
            subprocess.run([latency, "--churn-ms", "100", "--windows-stream", "--poll-workers", "2",
                            "--tls", HOST, root/"server-ca.crt", root/"client.crt", root/"client.key",
                            str(port), "20", "400", "1", "40"], stdout=output, check=True,
                           env=environment(root), timeout=15)
        args = ["verify-stream", stream, HOST, str(port), root]
        exact = execute("powercheck.py", *args, "--exact-population")
        assert exact["persistent"] + exact["expired"] == exact["checked"] == 40
        with redis.Redis(host=HOST, port=port, password=PASSWORD, ssl=True, ssl_check_hostname=True,
                         ssl_ca_certs=str(root/"server-ca.crt"), ssl_certfile=str(root/"client.crt"),
                         ssl_keyfile=str(root/"client.key"), socket_timeout=5) as client:
            assert client.set(b"outside-stream", b"unexpected")
        assert execute("powercheck.py", *args)["checked"] == 40
        assert b"unexpected final key count" in execute(
            "powercheck.py", *args, "--exact-population", "--expiry-wait-ms", "0", fail=True)

    with serve(root, owners, "--ring", "--durability", "durable", prefix="live") as (port, server):
        endpoint = [HOST, str(port), root]
        good = execute("live_capacity.py", "load", journal, *endpoint, "--first", str(first),
                       "--count", str(count), "--checkpoint-keys", "37", "--msetnx")
        assert good["written"] == count
        cmd = [*endpoint, "--latency", latency, "--rate", "1600", "--seconds", "1", "--ttl-ms", "100"]
        # An identical value with an unexpected deadline must fail before slot zero.
        with redis.Redis(host=HOST, port=port, password=PASSWORD, ssl=True, ssl_check_hostname=True,
                         ssl_ca_certs=str(root/"server-ca.crt"), ssl_certfile=str(root/"client.crt"),
                         ssl_keyfile=str(root/"client.key"), socket_timeout=5) as client:
            last = (first+count-1).to_bytes(8, "little")
            original = client.get(last)
            assert client.set(last, original, px=60000)
            for flags in (native, paired):
                assert b"recovery check failed" in execute(
                    "live_capacity.py", "verify", journal, *endpoint, *flags, fail=True)
            execute("live_churn.py", "run", journal, root/"bad", *cmd, fail=True)
            assert "WINDOW" not in (root/"bad").read_text()
            assert b"recovery check failed" in execute(
                "live_churn.py", "run", journal, root/"bad-paired", *cmd, "--paired-pttl", fail=True)
            assert "WINDOW" not in (root/"bad-paired").read_text()
            assert client.set(last, original)
            execute("live_capacity.py", "verify", journal, *endpoint)
            assert execute("live_capacity.py", "verify", journal, *endpoint, *native)["count"] == count
            # Reopen with a committed 111-key prefix and a partially present tail.
            sys.path.insert(0, str(tools))
            import capacity_journal
            from dataclasses import replace
            with capacity_journal.journal(journal) as db:
                state = capacity_journal.read(db)
                capacity_journal.save(db, replace(state, done=111))
            assert client.delete(last) == 1
            head = first.to_bytes(8, "little")
            saved = client.get(head)
            assert client.set(head, saved, px=60000)
            assert b"recovery check failed" in execute(
                "live_capacity.py", "resume", journal, *endpoint, *native, fail=True)
            assert client.get(last) is None and client.set(head, saved)
            resumed = execute("live_capacity.py", "resume", journal, *endpoint, *paired)
            assert resumed["checkpointed_before"] == 111 and resumed["written"] == 1 and resumed["reused"] == 8
        assert b"--read-only" in execute("live_capacity.py", "verify", journal, *endpoint,
                                         "--require-read-only", fail=True)
    with serve(root, owners, "--ring", "--read-only", prefix="live") as (port, _):
        for flags in ([], paired):
            checked = execute("live_capacity.py", "verify", journal, HOST, str(port), root,
                              "--require-read-only", *flags)
            assert checked["count"] == count and checked["recovery_id"].startswith("r")
        before = checked["recovery_id"]
        options = [*paired, "--scan-journal", root/"initial.scan", "--scan-chunk-keys", "37"]
        for previous in (0, 111):
            resumed = execute("live_capacity.py", "verify", journal, HOST, str(port), root, *options)
            assert resumed["recovery_id"] == before and resumed["count"] == count
            assert resumed["scan_resume"] == dict(chunk_keys=37, previous_positions=previous,
                                                   reused_checks=previous, current_checks=count-previous)
        print("verified protected capacity range", first, count, flush=True)
    # Hold the data constant to isolate the server-start check. After
    # churn, expired records trigger the initial DBSIZE check first.
    with serve(root, owners, "--ring", "--read-only", prefix="live") as (port, _):
        refusal = execute("live_capacity.py", "verify", journal, HOST, str(port), root, *options, fail=True)
        assert b"different read-only start" in refusal, refusal
    with serve(root, owners, "--ring", prefix="live") as (port, server):
        endpoint = [HOST, str(port), root]
        cmd = [*endpoint, "--latency", latency, "--rate", "1600", "--seconds", "1", "--ttl-ms", "100"]
        report = execute("live_churn.py", "run", journal, log, *cmd, "--engine-writes")
        assert report["commands"] == 1600 and report["deadlines"]["gets"] == 1360
        writes = report["engine_writes"]
        assert writes["sets"] == 240 and writes["payload_bytes"] == 240 * 8200
        assert writes["engine_bytes"] == writes["delta"]["pages_written"] * 4096
        assert writes["delta"]["logical_bytes"] == 240 * 8220 + 28 * writes["expiry_records"]
        assert b"--engine-writes requires run" in execute(
            "live_churn.py", "verify", journal, log, *endpoint, "--engine-writes", fail=True)
        with closing(sqlite3.connect(journal)) as db:
            seed, = db.execute("SELECT seed FROM progress").fetchone()
        assert seed.hex() not in log.read_text()
        # A real TLS size check against a small fixture must stop even a 100B
        # plan before preload. This exercises the 64-bit CLI, not capacity.
        probe = subprocess.run(
            [latency, "--churn-ms", "0", "--live-range", "0", "--verify-mget", str(owners),
             "--windows-stream", "--poll-workers", "2", "--tls", HOST, root/"server-ca.crt",
             root/"client.crt", root/"client.key", str(port), "20", "16000", "259200", "100000000000"],
            env=dict(environment(root), TOWER_CAPACITY_SEED=seed.hex()), timeout=10, capture_output=True)
        assert probe.returncode and b"unexpected reply" in probe.stderr and b"PRELOAD" not in probe.stdout
        assert b"keys=100000000000 " in probe.stdout and b"live_first=0 " in probe.stdout
        server.kill()
        assert server.wait(10) == -signal.SIGKILL

    with serve(root, owners, "--ring", "--read-only", prefix="live") as (port, _):
        protected = compare("verify", journal, log, HOST, str(port), root, "--require-read-only")
        assert protected["checked"] == count and protected["expired"] > 0
        assert protected["recovery_id"] != before
        refusal = execute("live_capacity.py", "verify", journal, HOST, str(port), root, *options, fail=True)
        assert b"unexpected initial key count" in refusal, refusal
        options = [*paired, "--scan-journal", root/"churn.scan", "--scan-chunk-keys", "37"]
        for previous in (0, 111):
            resumed = execute("live_churn.py", "verify", journal, log, HOST, str(port), root, *options)
            assert resumed["owner_counts"] == protected["owner_counts"]
            assert resumed["scan_resume"] == dict(chunk_keys=37, previous_positions=previous,
                                                   reused_checks=previous, current_checks=count-previous)
        print("verified protected expiry scan", protected["checked"], protected["expired"], flush=True)
    with serve(root, owners, "--ring", "--durability", "durable", prefix="live") as (port, _):
        args = [HOST, str(port), root]
        verified = compare("verify", journal, log, *args)
        assert protected["owner_counts"] == verified["owner_counts"]
        assert verified["checked"] == count and verified["digest"] == report["digest"]
        assert verified["persistent"] + verified["expired"] == count and verified["expired"] > 0
        counts = verified["owner_counts"]
        assert len(counts["keys"]) == owners and sum(counts["keys"]) == count
        assert counts["observed_keys"] == counts["persistent"]
        assert sum(counts["sets"]) == 240 and counts["changed"] == counts["keys"]
        expected = [0] * owners
        for i in range(first, first + count):
            expected[shard(i.to_bytes(8, "little"), owners)] += 1
        assert counts["keys"] == expected
        assert counts["persistent"] == [n - e for n, e in zip(expected, counts["expired"])]
        done = verified["completed_per_lane"]
        assert sum(done) == 1600 - verified["deadlines"]["final_backlog"]
        assert sum(counts["sets_in_window"]) == sum(
            (r + lane) % 20 in (0, 7, 14) for lane, n in enumerate(done) for r in range(n))
        assert verified["turnover"] == dict(in_window=False, after_drain=False,
                                            sets_required_per_owner=1365, pages_per_owner=4096)
        gated = subprocess.run([sys.executable, "-B", tools/"live_churn.py", "verify", journal, log,
                                *args, "--require-turnover"], env=environment(root), capture_output=True,
                               timeout=30)
        assert gated.returncode and b"incomplete turnover" in gated.stderr
        assert json.loads(gated.stdout)["owner_counts"] == counts
        altered = root/"wrong"
        data = log.read_text()
        altered.write_text(data.replace(" c0=", " c0=81 old="))
        assert b"invalid live completion" in execute("live_churn.py", "verify", journal, altered, *args, fail=True)
        fingerprint = data.split("seed0=", 1)[1].split()[0]
        altered.write_text(data.replace(f"seed0={fingerprint}", f"seed0={int(fingerprint) ^ 1}", 1))
        assert b"does not match" in execute("live_churn.py", "verify", journal, altered, *args, fail=True)
        # One corrupt byte in a persistent record must invalidate the scan.
        with redis.Redis(host=HOST, port=port, password=PASSWORD, ssl=True, ssl_check_hostname=True,
                         ssl_ca_certs=str(root/"server-ca.crt"), ssl_certfile=str(root/"client.crt"),
                         ssl_keyfile=str(root/"client.key"), socket_timeout=5) as client:
            # A stray persistent key fits under the original population
            # count after one or more keys expire.
            assert client.set(b"outside-capacity-range", b"stray")
            assert verified["persistent"] < client.dbsize() <= count
            assert b"unexpected final key count" in execute(
                "live_churn.py", "verify", journal, log, *args, "--expiry-wait-ms", "100", fail=True)
            assert client.delete(b"outside-capacity-range") == 1
            assert execute("live_churn.py", "verify", journal, log, *args,
                           "--expiry-wait-ms", "0")["persistent"] == verified["persistent"]
            for i in range(first, first + count):
                key = i.to_bytes(8, "little")
                data = client.get(key)
                if data:
                    assert client.set(key, data[:-1] + bytes([data[-1] ^ 1]))
                    break
        assert b"recovery mismatch" in execute("live_churn.py", "verify", journal, log, *args, fail=True)
        for flags in (native, paired):
            assert b"recovery check failed" in execute(
                "live_churn.py", "verify", journal, log, *args, *flags, fail=True)
    # The read-only phase spans 158 rounds. Neither the SET rotation
    # nor the TTL pattern aligns at resumption. Both mixed halves wrap.
    waits = [("wait", ["--prepare-values", "--poll-policy", "both"])] if sys.platform == "linux" else []
    for prefix, flags in (("pause", []), ("captured", []), *waits,
                          ("prepared", ["--prepare-values", "--due-sends", "--capture-cpu"]),
                          ("attempts", ["--prepare-values", "--due-sends", "--capture-attempts"])):
        journal, log = root/f"{prefix}.db", root/f"{prefix}.log"
        with serve(root, owners, "--ring", "--durability", "durable", prefix=prefix) as (port, server):
            endpoint = [HOST, str(port), root]
            execute("live_capacity.py", "load", journal, *endpoint, "--first", str(10**11-140),
                    "--count", "140", "--checkpoint-keys", "37", "--msetnx")
            run = [*endpoint, "--latency", latency, "--rate", "1580", "--seconds", "4", "--ttl-ms", "100"]
            for bad in ("0", "1", "4"):
                assert b"--read-seconds" in execute("live_churn.py", "run", journal, log, *run,
                                                    "--read-seconds", bad, fail=True)
            if flags:
                for bad in ([], ["--prepare-values", "--workers", "1"],
                            ["--prepare-values", "--sockets", "40"],
                            ["--prepare-values", "--owner-sockets", "local"]):
                    assert b"--due-sends" in execute("live_churn.py", "run", journal, log, *run,
                                                     "--due-sends", *bad, fail=True)
                assert b"--capture-cpu" in execute("live_churn.py", "run", journal, log, *run,
                                                   "--read-seconds", "2", "--capture-cpu", fail=True)
                assert b"--capture-attempts" in execute("live_churn.py", "run", journal, log, *run,
                    "--capture-window", "2", "4", "--read-seconds", "2",
                    "--capture-cpu", "--capture-attempts", fail=True)
            start_at = 2 if flags else 1
            if prefix == "wait":
                for bad in ([], ["--prepare-values", "--due-sends"], ["--prepare-values", "--workers", "1"],
                            ["--prepare-values", "--read-seconds", "2", "--capture-window", "1", "2"]):
                    assert b"--poll-policy" in execute("live_churn.py", "run", journal, log, *run,
                                                       "--poll-policy", "both", *bad, fail=True)
            capture = [] if prefix in ("pause", "wait") else ["--capture-window", str(start_at), "4"]
            if capture:
                assert b"--capture-window" in execute("live_churn.py", "run", journal, log, *run,
                    "--read-seconds", "2", "--rate", "70000", "--capture-window", "1", "4", fail=True)
                for a, b in (("0", "1"), ("2", "1"), ("4", "5")):
                    assert b"--capture-window" in execute("live_churn.py", "run", journal, log, *run,
                        "--read-seconds", "2", "--capture-window", a, b, fail=True)
            invocation = ["run", journal, log, *run, "--read-seconds", "2", *flags, *capture]
            if capture and flags and sys.platform == "linux":
                result = pause_workers(log, [sys.executable, "-B", tools/"live_churn.py", *invocation])
            else:
                result = execute("live_churn.py", *invocation)
            assert ("capture" in result) == bool(capture)
            if capture:
                trace = result["capture"]
                assert ("worker_cpu" in trace) == bool(flags)
                assert ("attempt_cpu" in trace) == (prefix == "attempts")
                if "attempt_cpu" in trace:
                    groups = trace["attempt_cpu"]["groups"]
                    assert groups["write"]["calls"] >= trace["rows"] and groups["read"]["calls"] >= trace["rows"]
                    assert groups["read_retry"]["calls"] > 0
                assert trace["rows"] == (5-start_at)*1580
                assert [w["second"] for w in trace["windows"]] == list(range(start_at, 5))
            assert ("due_sends" in result) == ("--due-sends" in flags)
            assert ("poll_policy" in result) == (prefix == "wait")
            if prefix == "wait":
                assert result["poll_policy"]["mode"] == "both"
                assert sum(w["reply_waits"] for w in result["poll_policy"]["workers"]) > 0
            assert ("preparation" in result) == bool(flags)
            if flags:
                prep = result["preparation"]
                assert prep["depth"] == 16 and prep["total"] == 6320
                assert 0 <= prep["overdue"] <= prep["deferred"] <= prep["total"]
            assert result["commands"] == 6320 and result["live"]["commands"] == 3160
            if hasattr(os, "sched_getaffinity"):
                assert result["client_cpus"] == sorted(os.sched_getaffinity(0))
            assert [q["sets"] for q in result["phases"]] == [237, 0, 237]
            assert [q["gets"] for q in result["phases"]] == [1343, 3160, 1343]
            server.kill()
            assert server.wait(10) == -signal.SIGKILL
        with serve(root, owners, "--ring", "--durability", "durable", prefix=prefix) as (port, _):
            endpoint = [HOST, str(port), root]
            recovered = compare("verify", journal, log, *endpoint)
            assert recovered["checked"] == 140 and recovered["digest"] == result["digest"]
            assert sum(recovered["owner_counts"]["sets"]) == 474
            if capture:
                assert recovered["capture"] == trace
                raw = log.with_name(log.name + ".capture")
                data = raw.read_bytes()
                assert len(data) == trace["rows"] * (312 if prefix == "attempts" else 136 if flags else 128)
                for bad, reason in ((data[:-1], b"capture size"), (data+b"x", b"capture size"),
                                    (data[:-1]+bytes([data[-1] ^ 1]), b"capture digest")):
                    raw.write_bytes(bad)
                    assert reason in execute("live_churn.py", "verify", journal, log, *endpoint, fail=True)
                raw.write_bytes(data)
            for old, new in [("read_seconds=2", "read_seconds=3"), ("PHASE index=2", "PHASE index=1"),
                             ("last_set_ns=0 ", "last_set_ns=1 "), ("gets=3160", "gets=3159")]:
                assert old in log.read_text()
                altered.write_text(log.read_text().replace(old, new, 1))
                execute("live_churn.py", "verify", journal, altered, *endpoint, fail=True)
            if flags:
                assert recovered.get("due_sends") == result.get("due_sends")
                assert recovered.get("poll_policy") == result.get("poll_policy")
                assert recovered["preparation"] == result["preparation"]
                for old, new in [("prepare_depth=16", "prepare_depth=15"),
                                 ("PREPARED total=6320", "PREPARED total=6319"),
                                 ("overdue=", "overdue=6321 bad=")]:
                    assert old in log.read_text()
                    altered.write_text(log.read_text().replace(old, new, 1))
                    assert b"invalid value preparation" in execute(
                        "live_churn.py", "verify", journal, altered, *endpoint, fail=True)
            print("verified mixed writes across continuous reads", prefix, flush=True)

    # Stop the durable process while the live client is still issuing work.
    # Only its checked prefix and at most one attempted SET per socket survive.
    cut_policy = ["--poll-policy", "both"] if sys.platform == "linux" else []
    for prefix, flags in (("cut20", ["--read-seconds", "2", "--prepare-values", *cut_policy]),
                          ("timeout20", ["--read-seconds", "2", "--prepare-values", "--due-sends",
                                         "--capture-window", "1", "3"]),
                          ("cut60", ["--sockets", "60"]),
                          ("cut100", ["--sockets", "100", "--owner-window", "4", "--paired-pttl"])):
        journal, log = root/f"{prefix}.db", root/f"{prefix}.log"
        start = 10**11 - 140
        with serve(root, owners, "--ring", "--durability", "durable", prefix=prefix) as (port, server):
            endpoint = [HOST, str(port), root]
            execute("live_capacity.py", "load", journal, *endpoint, "--first", str(start),
                    "--count", "140", "--checkpoint-keys", "37", "--msetnx")
            with connect(context(root), port) as (sock, stream):
                sock.sendall(encode("AUTH", PASSWORD))
                assert reply(stream) == b"+OK"
                sock.sendall(encode("GET", start.to_bytes(8, "little")))
                initial = reply(stream)
                assert len(initial) == 8192
            command = [sys.executable, "-B", tools/"live_churn.py", "run", journal, log, *endpoint,
                       "--latency", latency, "--rate", "1600", "--seconds", "6", "--ttl-ms", "100", *flags]
            with subprocess.Popen(command, env=environment(root), stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE) as client:
                deadline = time.monotonic() + 20
                while client.poll() is None and time.monotonic() < deadline:
                    if log.exists() and b"WINDOW second=1 " in log.read_bytes():
                        break
                    time.sleep(.01)
                if prefix == "timeout20":
                    server.send_signal(signal.SIGSTOP)
                    try:
                        out, err = client.communicate(timeout=15)
                        assert b"TCP receive timeout" in err and b"no_progress_ns=" in err, err
                        assert log.with_name(log.name + ".capture").stat().st_size == 0
                        assert b"CAPTURE " not in log.read_bytes()
                        assert b"due_sends=2" in log.read_bytes() and b"DUE_SENDS " not in log.read_bytes()
                    finally:
                        server.kill()
                else:
                    server.kill()
                    out, err = client.communicate(timeout=15)
                assert server.wait(10) == -signal.SIGKILL
                assert client.returncode and not out and b"sealed for verify-cut" in err, err
                assert PASSWORD.encode() not in err
        with serve(root, owners, "--ring", "--read-only", prefix=prefix) as (port, _):
            scan_options = [*paired, "--scan-journal", root/f"{prefix}.scan", "--scan-chunk-keys", "41"]
            for previous in (0, 123):
                protected = execute("live_churn.py", "verify-cut", journal, log,
                                    HOST, str(port), root, *scan_options)
                resumed = protected["scan_resume"]
                assert resumed["previous_positions"] == previous
                assert resumed["reused_checks"] + resumed["current_checks"] == 140
                assert resumed["current_checks"] >= len(protected["interrupted"]["pending"])
        with serve(root, owners, "--ring", "--durability", "durable", prefix=prefix) as (port, _):
            endpoint = [HOST, str(port), root]
            execute("live_churn.py", "verify", journal, log, *endpoint, fail=True)
            recovered = compare("verify-cut", journal, log, *endpoint)
            assert protected["owner_counts"] == recovered["owner_counts"]
            assert protected["pending_outcomes"] == recovered["pending_outcomes"]
            cut = recovered["interrupted"]
            if prefix == "cut20" and cut_policy:
                assert recovered["live"]["poll_policy"] == 4 and b"POLL_POLICY " not in log.read_bytes()
            assert recovered["live"].get("paired_pttl", False) == (prefix == "cut100")
            assert recovered["checked"] == 140 and recovered["complete"] is False
            stopped = cut["by_owner"]
            assert len(stopped) == owners and all(not o["refusals"] for o in stopped)
            assert sum(o["pending_gets"] + o["pending_sets"] for o in stopped) == cut["unresolved_commands"]
            for i, o in enumerate(stopped):
                assert o["pending_sets"] == sum(recovered["owner_counts"]["pending_" + k][i]
                                                for k in ("previous", "attempted", "indistinguishable"))
            if prefix == "cut100":
                assert recovered["live"]["owner_window"] == 4
                assert all(sum(o.values()) <= 4 for o in stopped)
            assert "turnover" not in recovered and "deadlines" not in recovered
            assert cut["complete_seconds"] >= 1 and cut["acknowledged_sets"] >= 240
            assert sum(recovered["owner_counts"]["sets"]) == cut["acknowledged_sets"]
            assert sum(recovered["pending_" + outcome] for outcome in
                       ("attempted", "previous", "indistinguishable")) == len(cut["pending"])
            altered.write_bytes(log.read_bytes()[:-2] + b"x\n")
            assert b"checksum" in execute("live_churn.py", "verify-cut", journal, altered, *endpoint, fail=True)
            with redis.Redis(host=HOST, port=port, password=PASSWORD, ssl=True, ssl_check_hostname=True,
                             ssl_ca_certs=str(root/"server-ca.crt"), ssl_certfile=str(root/"client.crt"),
                             ssl_keyfile=str(root/"client.key"), socket_timeout=5) as connection:
                # A newer version of this ID has already been acknowledged.
                assert connection.set(start.to_bytes(8, "little"), initial)
            assert b"recovery mismatch" in execute("live_churn.py", "verify-cut", journal, log, *endpoint, fail=True)
            for flags in (native, paired):
                execute("live_churn.py", "verify-cut", journal, log, *endpoint, *flags, fail=True)
            print("verified interrupted recovery", prefix, cut["acknowledged_sets"], len(cut["pending"]), flush=True)

    # Uneven partitions, including widths beyond the old fixed arrays.
    # Each key is revisited on the same socket after wrap.
    count = 140
    for sockets, flags in ((40, []), (60, []), (60, ["--prepare-values"]),
                           (100, ["--prepare-values", "--owner-window", "3", "--paired-pttl"])):
        prefix = f"split{sockets}" + ("-prepared" if flags else "")
        journal, log = root/f"{prefix}.db", root/f"{prefix}.log"
        with serve(root, owners, "--ring", "--durability", "durable", prefix=prefix) as (port, server):
            endpoint = [HOST, str(port), root]
            execute("live_capacity.py", "load", journal, *endpoint, "--first", str(10**11-count),
                    "--count", str(count), "--checkpoint-keys", "37", "--msetnx")
            run = [*endpoint, "--latency", latency, "--rate", "1600", "--seconds", "1", "--ttl-ms", "100"]
            if sockets == 100:
                for bad in ("81", "160", "520"):
                    error = execute("live_churn.py", "run", journal, log, *run, "--sockets", bad, fail=True)
                    assert (b"one key per socket" if bad == "160" else b"--sockets") in error
                    assert not log.exists()
                for bad in ("0", "101", "257"):
                    error = execute("live_churn.py", "run", journal, log, *run, "--sockets", "100",
                                    "--owner-window", bad, fail=True)
                    assert b"--owner-window" in error
                    assert not log.exists()
            result = execute("live_churn.py", "run", journal, log, *run, "--sockets", str(sockets),
                             "--workers", "3", *flags)
            assert ("preparation" in result) == bool(flags)
            assert result["live"].get("paired_pttl", False) == (sockets == 100)
            assert result["live"]["sockets"] == sockets and result["live"]["format"] == 3
            assert len(result["completed_per_socket"]) == sockets
            if sockets == 100:
                gate = result["owner_window"]
                assert gate["limit"] == 3 and len(gate["owners"]) == owners
                assert sum(o["commands"] for o in gate["owners"]) == 1600
                assert max(o["peak"] for o in gate["owners"]) <= 3
            else:
                assert "owner_window" not in result
            server.kill()
            assert server.wait(10) == -signal.SIGKILL
        with serve(root, owners, "--ring", "--durability", "durable", prefix=prefix) as (port, _):
            endpoint = [HOST, str(port), root]
            recovered = compare("verify", journal, log, *endpoint)
            assert recovered["checked"] == count and recovered["digest"] == result["digest"]
            assert sum(recovered["owner_counts"]["sets"]) == 240
            expected = [0] * owners
            writes = [0] * 20
            for slot in range(1600):
                r, lane = divmod(slot, 20)
                if (lane + r) % 20 in (0, 7, 14):
                    j = writes[lane] % 7
                    writes[lane] += 1
                    sock = lane + 20*(j % (sockets//20))
                    if r < result["last_round_per_socket"][sock]:
                        key = 10**11 - count + (31337*lane + 1000003*j) % 7 * 20 + lane
                        expected[shard(key.to_bytes(8, "little"), owners)] += 1
            assert expected == recovered["owner_counts"]["sets_in_window"]
            if sockets == 100:
                assert recovered["owner_window"] == gate
                for old, new in (("owner_window=3", "owner_window=0"), ("OWNER_WINDOW ", "WRONG "),
                                 (" peak0=", " peak0=4 old="), (" sets0=", " sets0=241 old=")):
                    assert old in log.read_text()
                    altered.write_text(log.read_text().replace(old, new, 1))
                    execute("live_churn.py", "verify", journal, altered, *endpoint, fail=True)
            altered.write_text(log.read_text().replace(" a0=", " a0=9999 old="))
            assert b"invalid split live prefix" in execute(
                "live_churn.py", "verify", journal, altered, *endpoint, fail=True)
            print("verified encrypted split capacity recovery", sockets, expected, flush=True)
    print("verified full-width capacity churn and encrypted recovery", owners, flush=True)


def group_witness(root, owners):
    tool = Path(__file__).resolve().parents[1] / "tools/group_witness.py"
    for action in ("write", "verify"):
        with serve(root, owners, "--ring", "--durability", "durable") as (port, server):
            output = subprocess.check_output(
                [sys.executable, "-B", tool, action, root/"drill.db", HOST, str(port), root,
                 "--groups", "2", "--rounds", "7"], env=dict(os.environ, TOWER_PASSWORD=PASSWORD),
                timeout=20)
            if action == "write":
                server.kill()
                assert server.wait(10) == -signal.SIGKILL
            else:
                assert json.loads(output) == dict(owners=owners, rounds=7, recorded=7*owners,
                    unresolved=0, prior=0, applied=0, prior_owners=[], checked=14*owners,
                    live=7*owners, anchors=owners)
    print("verified group witness CLI after encrypted restart", owners, flush=True)


def sparse_verifier(root, owners, binary):
    from functools import partial
    from network import Reopened
    from types import SimpleNamespace
    from unittest.mock import patch
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"tools"))
    from native_scan import sparse
    from sparse_epochs import payload, state, verify_population, version_width

    class Client(Reopened):
        def __init__(self, sock, stream):
            self.socket, self.stream = sock, stream

    def key(k):
        return k.to_bytes(8, "little") + bytes(range(248))

    def value(k, version):
        return payload(k, version)[:version_width(k)]

    with serve(root, owners, "--ring", "--word-index", prefix="scan") as (port, _), \
         connect(context(root), port) as (sock, stream), state(root) as db, \
         patch.dict(os.environ, TOWER_PASSWORD=PASSWORD):
        authenticate(sock, stream)
        client = Client(sock, stream)
        args = SimpleNamespace(host=HOST, port=port, certs=root, native_verifier=Path(binary), verify_workers=4)
        native = partial(sparse, args)
        keys = 259
        changed = {0: 1 << 43, 1: 42, 5: 95, keys-1: 1}
        pending = {5: [305, 307], 6: [306]}
        attempts = [[(5, 305), (6, 306), (5, 307)]]
        with db:
            db.executemany("INSERT INTO versions VALUES (?,?)", changed.items())
        for k in range(keys):
            assert client("SET", key(k), value(k, changed.get(k, 0))) == b"+OK"

        def run(reader, failure=False):
            stats = {}
            try:
                result = verify_population(client, db, keys, pending, attempts=attempts,
                                           native=reader, owners=owners, stats=stats)
            except ValueError:
                if not failure:
                    raise
                return
            assert not failure and stats["elapsed_ns"] > 0
            if reader:
                assert sum(stats["owners"]["skipped"]) == 2
                assert sum(stats["owners"]["checked"]) == keys-2
            return result

        for count, (k, v) in enumerate([(5, 95), *attempts[0]]):
            assert client("SET", key(k), value(k, v)) == b"+OK"
            assert run(None) == run(native) and run(native)["pending_published"] == count
        # The final version of 5 requires publication of the intervening 6.
        assert client("SET", key(6), value(6, 0)) == b"+OK"
        run(native, True)
        assert client("SET", key(6), value(6, 306)) == b"+OK"
        for k in (0, 1, 127, 5):
            expected = value(k, 307 if k == 5 else changed.get(k, 0))
            for bad in (expected[:-1] + bytes([expected[-1] ^ 1]), value(k, 19)):
                assert client("SET", key(k), bad) == b"+OK"
                run(native, True)
            assert client("SET", key(k), expected, "PX", 60000) == b"+OK"
            run(native, True)
            assert client("SET", key(k), expected) == b"+OK"
        assert client("SET", "outside", "value") == b"+OK"
        run(native, True)
        assert client("DEL", "outside") == b":1"
        assert run(native)["checked"] == keys

        # Fail closed on malformed sparse input even if the first records
        # all match. The subprocess must never report partial coverage.
        cmd = [binary, "--sparse", HOST, root/"server-ca.crt", root/"client.crt", root/"client.key"]
        for tail in ("0 0 extra", "1 0 0", "1 0 0 0", "2 0 1 42 1 42", "2 0 1 42 0 5",
                     "0 2 5 5", f"1 0 {keys} 1", f"1 0 0 {(1<<43)+1}"):
            result = subprocess.run(cmd, input=f"{port} {keys} {owners} 2 {tail}".encode(),
                                    capture_output=True, timeout=10)
            assert result.returncode and not result.stdout and PASSWORD.encode() not in result.stderr
    import native_scan
    with serve(root, owners, "--ring", "--word-index", "--read-only", prefix="scan") as (port, _), \
         connect(context(root), port) as (sock, stream), state(root) as db, \
         patch.dict(os.environ, TOWER_PASSWORD=PASSWORD):
        authenticate(sock, stream)
        client = Client(sock, stream)
        args.port = port
        args.scan_journal = root/"pending.scan"
        args.scan_chunk_keys = 83
        with db:
            db.executemany("INSERT INTO versions VALUES (?,?)", changed.items())
        part = native_scan.sparse_range
        calls = []

        def interrupt(*fields):
            calls.append(fields[-1])
            if len(calls) == 2:
                raise ConnectionError("interrupted after the first range")
            return part(*fields)

        def verify():
            return verify_population(client, db, keys, pending, attempts=attempts, native=native,
                                     owners=owners, require_read_only=True)

        with patch.object(native_scan, "sparse_range", interrupt):
            try:
                verify()
            except ConnectionError:
                assert calls == [[0, 83], [83, 166]]
            else:
                raise AssertionError("missing interrupted native range")
        # Even a change in the sealed prefix must invalidate this cursor.
        with db:
            db.execute("UPDATE versions SET version=41 WHERE id=1")
        try:
            verify()
        except ValueError as error:
            assert "expected data" in str(error)
        else:
            raise AssertionError("accepted different confirmed versions")
        with db:
            db.execute("UPDATE versions SET version=42 WHERE id=1")
        for prior in (83, 249):
            restored = verify()
            assert restored["pending_published"] == 3 and restored["pending_attempted"] == 2
            assert restored["scan_resume"] == dict(chunk_keys=83, previous_positions=prior,
                                                   reused_checks=prior-2, current_checks=keys-prior+2)
        print("verified resumed pending writes", restored["checked"], restored["pending_published"], flush=True)
    print("verified sparse scan failures and ordered pending writes", flush=True)


def sparse_epochs(root, owners, latency, continuous=False, depth=0):
    tool = Path(__file__).resolve().parents[1] / "tools/sparse_epochs.py"
    prefix = f"continuous-{depth}" if continuous else "epochs"
    journal = root/prefix
    flags = ["--continuous"] if continuous else []
    pipeline = ["--pipeline-depth", str(depth)] if depth else []
    rate = 1200 if continuous else 1201

    def run(action, *options):
        data = subprocess.check_output([sys.executable, "-B", tool, action, journal, *flags, *options],
                                       env=environment(root), timeout=45)
        return [json.loads(row) for row in data.splitlines()]

    with serve(root, owners, "--ring", "--word-index", prefix=prefix) as (port, server):
        rows = run("write", HOST, str(port), root, "--latency", latency, "--keys", "1024",
                   "--owners", str(owners), "--seconds", "1", "--epochs", "3", "--rate", str(rate),
                   "--clients", "8", "--workers", "2", *pipeline)
        server.kill()
        assert server.wait(10) == -signal.SIGKILL
    replay = run("audit")
    with serve(root, owners, "--ring", "--word-index", "--read-only", prefix=prefix) as (port, _):
        result = run("verify", HOST, str(port), root)
        measured = run("verify", HOST, str(port), root, "--verify-stats", "--require-read-only")
        marker = measured[-1].pop("recovery_id")
        verifier = Path(latency).resolve().with_name("live_verify")
        wrong = marker[:-1] + ("1" if marker.endswith("0") else "0")
        denied = subprocess.run([verifier, "--recovery-id", wrong, "--sparse", HOST,
                                 root/"server-ca.crt", root/"client.crt", root/"client.key"],
                                env=environment(root), input=f"{port} 1 {owners} 1 0 1 0".encode(),
                                timeout=15, capture_output=True)
        # No data reads are needed in this all-pending plan. The marker alone must fail it.
        assert denied.returncode and not denied.stdout and PASSWORD.encode() not in denied.stderr
        stats = measured[-1].pop("scan")
        assert measured == result and stats["elapsed_ns"] > 0 and not stats["workers"]
        for workers in ("1","4"):
            measured = run("verify", HOST, str(port), root, "--native-verifier",
                           Path(latency).resolve().with_name("live_verify"), "--verify-workers", workers,
                           "--verify-stats", "--require-read-only")
            assert measured[-1].pop("recovery_id") == marker
            stats = measured[-1].pop("scan")
            assert measured == result and stats["elapsed_ns"] > 0 and stats["workers"] == int(workers)
            assert sum(stats["owners"]["checked"]) == 1024
        cursor = root/f"{prefix}.scan"
        checkpoint = ["--native-verifier", verifier, "--verify-workers", "2", "--scan-journal",
                      cursor, "--scan-chunk-keys", "151", "--verify-stats"]
        if depth:
            import select
            with subprocess.Popen([sys.executable, "-B", tool, "verify", journal, *flags, HOST,
                                   str(port), root, *checkpoint], env=environment(root),
                                  stderr=subprocess.PIPE, stdout=subprocess.DEVNULL) as proc:
                try:
                    assert select.select([proc.stderr], [], [], 30)[0]
                    assert proc.stderr.readline().strip() == b"scan_checkpoint=151 population=1024"
                finally:
                    proc.kill()
                assert proc.wait(10) == -signal.SIGKILL
        for repeat in range(2):
            measured = run("verify", HOST, str(port), root, *checkpoint)
            resume = measured[-1].pop("scan_resume")
            assert measured[-1].pop("recovery_id") == marker
            totals = measured[-1].pop("scan")["owners"]
            assert sum(totals["checked"]) == 1024 and sum(totals["id_sum"]) == 1023*512
            assert measured == result
            prior = resume["previous_positions"]
            assert prior % 151 == 0 and (prior > 0) == bool(repeat or depth)
            assert not repeat or prior == 906
            assert resume["reused_checks"] == prior and resume["current_checks"] == 1024-prior
            print("verified scan resume", prefix, prior, 1024-prior, flush=True)
    with serve(root, owners, "--ring", "--word-index", "--read-only", prefix=prefix) as (port, _):
        denied = subprocess.run([sys.executable, "-B", tool, "verify", journal, *flags, HOST,
                                 str(port), root, *checkpoint], env=environment(root), timeout=30,
                                capture_output=True)
        assert denied.returncode and b"different read-only start" in denied.stderr
        assert b'"checked"' not in denied.stdout
    assert replay[:-1] == result[:-1]
    assert rows == (replay[-1:] if continuous else replay[:-1])
    assert replay[-1]["replies"] == rate*3 and replay[-1]["inherited_gets"] == 477
    assert replay[-1]["acknowledged_sets"] == (548 if continuous else 549) and not replay[-1]["interrupted"]
    extra = {}
    if depth:
        assert replay[-1]["pipeline_depth"] == depth and replay[-1]["pending_keys"] == 0
        extra["pending_published"] = 0
    assert result[-1] == dict(replay[-1], checked=1024, pending_attempted=0, pending_previous=0, **extra)
    print("verified sparse epoch CLI after encrypted restart", owners, prefix, flush=True)


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    certificates(root)
    multiple = not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) >= 2
    if sys.argv[2:] == ["--client-limit"]:
        client_limit(root)
    elif sys.argv[2:] == ["--group-witness"]:
        group_witness(root, 2 if multiple else 1)
    elif sys.argv[2:3] == ["--sparse-verifier"]:
        sparse_verifier(root, 2 if multiple else 1, sys.argv[3])
    elif sys.argv[2:3] == ["--sparse-epochs"]:
        sparse_epochs(root, 2 if multiple else 1, sys.argv[3])
        sparse_epochs(root, 2 if multiple else 1, sys.argv[3], continuous=True)
        sparse_epochs(root, 2 if multiple else 1, sys.argv[3], continuous=True, depth=4)
    elif len(sys.argv) > 2:
        with serve(root, 2 if multiple else 1) as (port, _):
            check(root, port, PASSWORD)
            benchmark(sys.argv[2], root, port, PASSWORD, HOST)
        live_churn(root, 2 if multiple else 1, sys.argv[2])
    else:
        invalid(root)
        if multiple:
            for slots in (False, True):
                for mode in (None, "control", "scan", "collect", "send"):
                    early_delivery(root, slots=slots, mode=mode)
        for owners in ([0, 1, 2] if multiple else [0, 1]):
            exercise(root, owners)
            admission(root, owners)
        if sys.platform == "linux":
            handshakes(root/"worker")
