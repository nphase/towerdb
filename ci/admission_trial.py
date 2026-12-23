# SPDX-License-Identifier: BUSL-1.1
"""Fresh authenticated connections on a separate CPU from the timed workload."""
import json
import os
import socket
import ssl
import subprocess
import time

from admission_report import HZ, SECOND, connections
from durable_report import check
from network import encode, reply


def join(context, address, host, packet, due):
    while True:
        now = time.monotonic_ns()
        if now >= due:
            break
        time.sleep((due-now)/SECOND)
    with socket.socket() as raw:
        raw.settimeout(5)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw.connect(address)
        connected = time.monotonic_ns()
        with context.wrap_socket(raw, server_hostname=host) as sock, sock.makefile("rb") as stream:
            tls = time.monotonic_ns()
            check(sock.version() == "TLSv1.3" and not sock.session_reused, "expected fresh TLS 1.3")
            sock.sendall(packet)
            check(reply(stream) == b"+OK", "admission AUTH failed")
            auth = time.monotonic_ns()
            sock.sendall(encode("PING") + encode("QUIT"))
            check(reply(stream) == b"+PONG" and reply(stream) == b"+OK", "admission probe failed")
            done = time.monotonic_ns()
    return [stamp-due for stamp in (now, connected, tls, auth, done)]


def clock_phase(origin):
    # Only the position within the minute leaves the client. Bracket the
    # realtime sample with the same monotonic clock used by the load driver.
    before = time.monotonic_ns()
    wall = time.time_ns()
    after = time.monotonic_ns()
    return [(wall + origin - (before + after)//2) % (60*SECOND), after-before]


def run(cmd, limit, args, case, *, gap_fd=None, tcp_fd=None):
    # Reuse the trust store, never a TLS session or an authenticated connection.
    ctx = ssl.create_default_context(cafile=args.certs / "server-ca.crt")
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(args.certs / "client.crt", args.certs / "client.key")
    packet = encode("AUTH", os.environ["TOWER_PASSWORD"])
    address = (socket.gethostbyname(args.host), 6502)
    affinity = os.sched_getaffinity(0)
    burst = case.startswith("cycle-nativeburst-")
    stamps = []
    start = time.monotonic_ns()
    options = {}
    if gap_fd is not None:
        options = dict(pass_fds=(gap_fd,), env=dict(os.environ, TOWER_SCRATCH_GAPS_FD=str(gap_fd)))
    if tcp_fd is not None:
        check(gap_fd is not None and tcp_fd != gap_fd, "TCP recording requires separate gap file")
        options["pass_fds"] = (gap_fd, tcp_fd)
        options["env"]["TOWER_SCRATCH_TCP_FD"] = str(tcp_fd)
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, bufsize=0, **options) as child:
        try:
            os.sched_setaffinity(0, {3})
            plan = child.stdout.readline(1024)
            marker, stamp = child.stdout.readline(128).split()
            origin = int(stamp)
            check(plan.startswith(b"keys=") and marker == b"SCHEDULE_NS" and
                  start < origin <= time.monotonic_ns() + SECOND, "missing client schedule")
            handoff = case.startswith(("cycle-nativeinline", "cycle-nativeworker"))
            if handoff:
                phase = clock_phase(origin)
            cpu = time.thread_time_ns()
            if burst:
                import burst_trial
                detail = dict(bursts=burst_trial.run(ctx, address, args.host, packet, origin, case))
            else:
                for i in range(connections(case)):
                    check(child.poll() in (None, 0, 3), "load failed during connection schedule")
                    due = origin + i * SECOND // HZ
                    stamps.append(join(ctx, address, args.host, packet, due))
                detail = dict(hz=HZ if stamps else 0, times=stamps)
            cpu = time.thread_time_ns() - cpu
            remaining = limit - (time.monotonic_ns()-start)/SECOND
            data, _ = child.communicate(timeout=max(1, remaining))
            check(child.returncode in (0, 3), "load failed")
            if handoff:
                detail["clock"] = [phase, clock_phase(origin)]
        finally:
            os.sched_setaffinity(0, affinity)
            if child.poll() is None:
                child.kill()
    record = dict(cpu=3, cpu_ns=cpu, **detail)
    log = plan + data + b"ADMISSION " + json.dumps(record, separators=(",", ":")).encode() + b"\n"
    return subprocess.CompletedProcess(cmd, child.returncode, log)
