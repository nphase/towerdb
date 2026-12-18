# SPDX-License-Identifier: BUSL-1.1
"""Saturate the pending limit on the private native TLS fixture during the timed stream."""
from contextlib import ExitStack
import socket
import ssl
import time

from burst_report import CAP, SECOND, schedule
from durable_report import check
from network import encode, reply


def run(ctx, address, host, packet, origin, case):
    def wait(offset):
        delay = origin + offset - time.monotonic_ns()
        if delay > 0:
            time.sleep(delay / SECOND)

    def tcp(stack):
        sock = stack.enter_context(socket.create_connection(address, timeout=3))
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return sock

    def secure(stack):
        sock = stack.enter_context(ctx.wrap_socket(tcp(stack), server_hostname=host))
        check(sock.version() == "TLSv1.3" and not sock.session_reused, "expected fresh TLS")
        stream = stack.enter_context(sock.makefile("rb"))
        sock.sendall(packet)
        check(reply(stream) == b"+OK", "AUTH failed on control connection")
        return sock, stream

    def info(**expected):
        deadline = time.monotonic() + 2
        while True:
            control.sendall(encode("INFO"))
            data = reply(reader)
            fields = {}
            for line in data.splitlines():
                key, _, value = line.partition(b":")
                if key.startswith((b"mtls_", b"reactor_")) and value.isdigit():
                    fields[key.decode()] = int(value)
            if all(fields["mtls_" + key] == value for key, value in expected.items()):
                return fields
            check(time.monotonic() < deadline, "pending slots or counters did not settle")
            time.sleep(.002)

    def timing():
        return time.monotonic_ns() - origin

    results = []
    wait(SECOND)
    with ExitStack() as session:
        control, reader = secure(session)
        for due, mode in schedule(case):
            wait(due)
            start = timing()
            base = info(pending=0, pending_limit=CAP)
            with ExitStack() as active:
                sockets = [tcp(active) for _ in range(CAP)]
                if mode == "partial":
                    for sock in sockets:
                        sock.sendall(b"\x16\x03")
                else:
                    # Put all ClientHellos on the wire before completing
                    # the handshakes. Withhold AUTH until after the hold.
                    sockets = [active.enter_context(ctx.wrap_socket(raw, server_hostname=host,
                               do_handshake_on_connect=False)) for raw in sockets]
                    for sock in sockets:
                        sock.setblocking(False)
                        try:
                            sock.do_handshake()
                        except ssl.SSLWantReadError:
                            pass
                    for sock in sockets:
                        sock.settimeout(3)
                        sock.do_handshake()
                        check(sock.version() == "TLSv1.3" and not sock.session_reused, "unexpected TLS")
                handshakes = base["mtls_handshakes"] + (CAP if mode == "auth" else 0)
                full = info(pending=CAP, handshakes=handshakes)
                filled = timing()
                # New connections must be closed before their TLS handshake.
                for _ in range(CAP):
                    with socket.create_connection(address, timeout=3) as raw:
                        try:
                            with ctx.wrap_socket(raw, server_hostname=host):
                                raise ValueError("established TLS while full")
                        except (ConnectionResetError, BrokenPipeError, ssl.SSLEOFError):
                            pass
                time.sleep(.2)
                held = info(pending=CAP, handshakes=handshakes,
                            limit_refused=base["mtls_limit_refused"] + CAP)
                release = timing()
                if mode == "auth":
                    for sock in sockets:
                        sock.sendall(packet + encode("PING") + encode("QUIT"))
                    for sock in sockets:
                        with sock.makefile("rb") as stream:
                            check([reply(stream) for _ in range(3)] == [b"+OK", b"+PONG", b"+OK"],
                                  "burst client authentication or reply failed")
            info(pending=0)
            with ExitStack() as replacement:
                fresh, stream = secure(replacement)
                fresh.sendall(encode("PING") + encode("QUIT"))
                check([reply(stream), reply(stream)] == [b"+PONG", b"+OK"], "fresh connection failed")
            added = 1 + (CAP if mode == "auth" else 0)
            after = info(pending=0, authenticated=base["mtls_authenticated"] + added,
                         abandoned=base["mtls_abandoned"] + (CAP if mode == "partial" else 0))
            counters = {k: after["mtls_" + k] - base["mtls_" + k]
                        for k in ("handshakes", "authenticated", "abandoned", "limit_refused")}

            def delta(key):
                return [held[f"reactor_{i}_{key}"] - full[f"reactor_{i}_{key}"] for i in range(4)]

            results.append(dict(mode=mode, times=[start, filled, release, timing()],
                                slots=[full["mtls_pending"], held["mtls_pending"], after["mtls_pending"]],
                                reads=delta("async_gets"), commits=delta("async_commits"),
                                cleaned=delta("ring_async_commits"), counters=counters))
    return results
