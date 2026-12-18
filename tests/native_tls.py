# SPDX-License-Identifier: BUSL-1.1
"""Use a fresh PKI, loopback and disposable shard files only."""
from contextlib import contextmanager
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
def serve(root, owners):
    port = free_port()
    extra = ["--reactor", "--shards", str(owners)] if owners else []
    if owners > 1:
        extra += ["--rotate-accept", "--adaptive-wake"]
    args = [sys.argv[1], "--file", root/f"store-{owners}", "--pages", "4096", "--keys", "1024",
            "--mtls-bind", HOST, "--port", str(port), *extra]
    proc = subprocess.Popen(args, env=environment(root), stdout=subprocess.PIPE)
    try:
        assert f"ready mtls://{HOST}:{port} ".encode() in proc.stdout.readline()
        yield port, proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            assert proc.wait(10) == 0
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


def exercise(root, owners):
    ctx = context(root)
    with serve(root, owners) as (port, proc):
        unauthorized(root, port)
        if owners == 1:
            deadlines(ctx, port)
        pipeline(ctx, port)
        backpressure(ctx, port)
        proc.kill()
        assert proc.wait(10) == -signal.SIGKILL
    with serve(root, owners) as (port, _), connect(ctx, port) as (tls, stream):
        authenticate(tls, stream)
        tls.sendall(b"".join(encode("GET", k) for k in KEYS))
        assert [reply(stream), reply(stream)] == VALUES
    print("verified native TLS admission, pipelining, slow reader and recovery", owners, flush=True)


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    certificates(root)
    multiple = not hasattr(os, "sched_getaffinity") or len(os.sched_getaffinity(0)) >= 2
    if len(sys.argv) > 2:
        with serve(root, 2 if multiple else 1) as (port, _):
            check(root, port, PASSWORD)
            benchmark(sys.argv[2], root, port, PASSWORD, HOST)
    else:
        invalid(root)
        for owners in ([0, 1, 2] if multiple else [0, 1]):
            exercise(root, owners)
