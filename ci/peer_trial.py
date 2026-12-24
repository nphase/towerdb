# SPDX-License-Identifier: BUSL-1.1
"""Measure a dedicated two-host, authenticated SPDK fixture with paired traces."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import tempfile
import time
import redis

from network_trial import ROOT, process, retransmits, ticks, wait_port
from proxy_trial import backend_stats, proxy_settings
from stall_report import read_trial


def plan(smoke):
    if smoke:
        return [(1000, False, True), (1000, True, False)]
    return ([(4500, hot, False) for hot in (False, True)] +
            [(rate, hot, True) for rate in (1000, 3000, 4500, 4500) for hot in (False, True)] +
            [(4500, hot, False) for hot in (True, False)])


def channel(args, stack, i, *, port=6590):
    # A separate mutual TLS socket exchanges a start signal and the client
    # timestamps after the measured run. No trace bytes enter the database.
    root, address = args.certs, (args.host, port)
    if args.role == "server":
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(root / "server.pem")
        ctx.load_verify_locations(root / "client-ca.crt")
        ctx.verify_mode = ssl.CERT_REQUIRED
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        listener = stack.enter_context(socket.create_server(address))
        listener.settimeout(900 if i == 0 else 90)
        sock = stack.enter_context(listener.accept()[0])
        listener.close()
        sock.settimeout(120)
        return stack.enter_context(ctx.wrap_socket(sock, server_side=True))
    ctx = ssl.create_default_context(cafile=str(root / "server-ca.crt"))
    ctx.load_cert_chain(root / "client.crt", root / "client.key")
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    deadline = time.monotonic() + (1200 if i == 0 else 90)
    while True:
        try:
            sock = stack.enter_context(socket.create_connection(address, timeout=2))
            break
        except (ConnectionRefusedError, TimeoutError):
            if time.monotonic() > deadline:
                raise
            time.sleep(.25)
    sock.settimeout(120)
    return stack.enter_context(ctx.wrap_socket(sock, server_hostname=args.host))


def signal(i, rate, hot, trace, probe, workers, poll_proxy):
    return f"{i} {rate} {int(hot)} {int(trace)} {probe or 'mixed'} {workers} {int(poll_proxy)}\n".encode()


def client(args, i, rate, hot, trace, probe, workers):
    root = args.certs
    cmd = ["taskset", "-c", "6-7", "./latency"]
    if trace:
        cmd.append("--trace-requests")
    if probe:
        cmd.extend(["--probe", "ping" if probe == "ping" else "get"])
    if workers:
        cmd.extend(["--poll-workers", str(workers)])
    cmd.extend(["--tls", args.host, root / "server-ca.crt", root / "client.crt", root / "client.key",
                "6502", "16", str(rate), "8"])
    if probe != "ping":
        cmd.extend(["128", probe] if probe else ["4096", "8192"])
    if hot:
        cmd.extend(["128", "90"])
    with ExitStack() as stack:
        control = channel(args, stack, i)
        stream = stack.enter_context(control.makefile("rb"))
        if stream.readline(100) != signal(i, rate, hot, trace, probe, workers, args.poll_proxy):
            raise ValueError("trial plan mismatch")
        start = retransmits()
        data = subprocess.check_output(cmd, timeout=90)
        control.sendall(f"{retransmits() - start} {len(data)}\n".encode() + data)
        if stream.readline(16) != b"OK\n":
            raise ValueError("trace transfer failed")


def server(args, i, rate, hot, trace, probe, workers):
    cmd = ["taskset", "-c", "0-3", "./towerd", "--reactor", "--keys", "8192", "--read-depth", "8",
           "--cache-mib", "4", "--durability", "durable", "--overlap-reads", "--async-writes"]
    if probe:
        cmd = ["taskset", "-c", "0-3", "./towerd", "--reactor", "--keys", "128",
               "--cache-mib", "4", "--durability", "durable", "--pages", "8192"]
    elif args.ram_test:
        cmd.extend(["--nvme-tcp", "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 "
                    "subnqn:nqn.2025-01.io.towerdb:stall"])
        if not i:
            cmd.append("--initialize")
    else:
        cmd.extend(["--nvme-pcie", args.transport])
    if trace:
        cmd.append("--trace-requests")
    with tempfile.TemporaryDirectory(dir="/dev/shm" if probe else None) as name:
        work = Path(name)
        if probe:
            cmd.extend(["--file", str(work / "fixture")])
        with ExitStack() as stack:
            log = stack.enter_context((work / "server").open("x"))
            db = stack.enter_context(process(cmd, stdout=log))
            wait_port("127.0.0.1", 6380, 120, db)
            admin = stack.enter_context(redis.Redis(host="127.0.0.1", port=6380, socket_timeout=5,
                                                     password=os.environ["TOWER_PASSWORD"]))
            if admin.dbsize() != (4096 if i and not probe else 0):
                raise ValueError("expected an initialized empty fixture or previous pass")
            stats = work / "stats"
            cfg = (ROOT / "deploy/haproxy.cfg").read_text().replace(
                "global\n", f"global\n    stats socket {stats} mode 600 level user\n")
            (work / "proxy.cfg").write_text(cfg)
            env = dict(os.environ, TOWER_TLS_LISTEN=f"{socket.gethostbyname(args.host)}:6502",
                       TOWER_LOCAL_PORT="6380", TOWER_SERVER_PEM=str(args.certs / "server.pem"),
                       TOWER_CLIENT_CA=str(args.certs / "client-ca.crt"))
            profile = ["-f", ROOT / "deploy/haproxy-poll.cfg"] if args.poll_proxy else []
            proxy = stack.enter_context(process(["taskset", "-c", "4", "haproxy", "-db", *profile,
                                                  "-f", work / "proxy.cfg"], proxy=True, env=env))
            wait_port(args.host, 6502, 10, proxy)
            live = proxy_settings(stats)
            if live != {"Nbthread": 1, "BusyPolling": int(args.poll_proxy)} or os.sched_getaffinity(proxy.pid) != {4}:
                raise ValueError("unexpected live proxy settings")
            control = channel(args, stack, i)
            stream = stack.enter_context(control.makefile("rb"))
            initial = admin.info() if probe else None
            r0, t0, p0 = retransmits(), ticks(db), ticks(proxy)
            begin = time.monotonic_ns()
            control.sendall(signal(i, rate, hot, trace, probe, workers, args.poll_proxy))
            remote, length = map(int, stream.readline(100).split())
            factor = 1e12 / ((time.monotonic_ns() - begin) * os.sysconf("SC_CLK_TCK"))
            metrics = dict(retransmits=retransmits() - r0, client_retransmits=remote,
                           server_millicpu=round(factor * (ticks(db) - t0)),
                           proxy_millicpu=round(factor * (ticks(proxy) - p0)),
                           backend=backend_stats(stats), proxy_settings=live)
            if not 0 < length <= 8 * 1024 * 1024:
                raise ValueError("client log length")
            data = stream.read(length)
            if len(data) != length:
                raise ValueError("short client log")
            (work / "client").write_bytes(data)
            info = admin.info()
            keys = (0 if probe == "ping" else 128) if probe else 4096
            if info["keys"] != keys or info["rejected_commands"] or info["reactor_queue_depth"]:
                raise ValueError("server totals")
            if probe:
                metrics.update(probe=probe, keys=info["keys"], cache_mib=info["cache_mib"])
                metrics.update({k: info[k] - initial[k] for k in
                                ("pages_read", "pages_written", "cache_page_hits", "cache_page_misses",
                                 "commit_generations")})
            (work / "info").write_text("".join(f"{k}:{v}\n" for k, v in info.items()))
            control.sendall(b"OK\n")
        if trace:
            summary = read_trial(work)
        else:
            summary = {}
            for line in data.decode().splitlines():
                key, *fields = line.split()
                if key.startswith(("keys=", "ping_only=", "get_only=")):
                    fields.insert(0, key)
                    key = "plan"
                summary[key.lower()] = {k: int(v) for k, v in (f.split("=") for f in fields)}
        if summary["plan"].get("poll_workers", 0) != workers:
            raise ValueError("unexpected client scheduling policy")
        metrics.update(index=i, trace=trace, commits=info["async_commits"], checkpoints=info["checkpoints"])
        print("PEER_RESULT", json.dumps(dict(**metrics, **summary), separators=(",", ":")), flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role", choices=("client", "server"))
    cli.add_argument("host", help="private DNS name shared by both hosts and the certificate")
    cli.add_argument("certs", type=Path)
    cli.add_argument("--transport", help="empty initialized disposable PCIe test fixture")
    cli.add_argument("--ram-test", action="store_true", help="only inside the isolated stall.sh fixture")
    cli.add_argument("--controls", action="store_true", help="compare PING and cached GETs on temporary files")
    cli.add_argument("--poll-workers", type=int, choices=range(1, 17), default=0,
                     help="use polling workers for the mixed two-host schedule")
    cli.add_argument("--compare-clients", action="store_true", help="pair both drivers on each control")
    cli.add_argument("--poll-proxy", action="store_true", help="use a dedicated polling proxy on CPU 4")
    args = cli.parse_args()
    if args.compare_clients and not args.controls or args.controls and args.poll_workers:
        cli.error("use --compare-clients with --controls or --poll-workers for mixed traffic")
    if args.controls and (args.ram_test or args.transport):
        cli.error("the controls always use temporary files")
    if args.role == "server" and not (args.controls or args.ram_test or args.transport):
        cli.error("specify a disposable --transport")
    probes = ("ping", "8", "8192", "8192", "8", "ping")
    if args.controls:
        trials = []
        for i, probe in enumerate(probes):
            order = (0, 2) if i < 3 else (2, 0)
            for workers in order if args.compare_clients else (0,):
                trials.append((4500, False, False, probe, workers))
    else:
        trials = [(*t, None, args.poll_workers) for t in plan(args.ram_test)]
    for number, (rate, hot, trace, probe, workers) in enumerate(trials):
        print("PEER_START", number, rate, hot, trace, "proxy=" + str(int(args.poll_proxy)), flush=True)
        (server if args.role == "server" else client)(args, number, rate, hot, trace, probe, workers)
    print("PEER_COMPLETE", args.role, flush=True)
