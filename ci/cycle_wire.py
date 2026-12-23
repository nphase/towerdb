# SPDX-License-Identifier: BUSL-1.1
"""Compare four routes without joining absolute timestamps from separate hosts."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import resource
import secrets
import socket
import subprocess
import tempfile
import time

import wire_hosts
from cycle_report import (ADMISSIONS, MAINTENANCE, MULTI, OWNER_WATCHED, PCIE, PROFILED, SPACE, STREAMING, TARGET_WATCHED, WATCHED, WIRE_SUITES,
                          proxy_mode, space_arm, validate, wire_arguments, wire_order)
from cycle_trial import run
from durable_report import check
from network_trial import ROOT, process, retransmits, ticks
from owner_watch import check_clock, clock_domain, extract_origin
from peer_trial import channel
from proxy_trial import backend_stats, proxy_settings
from spdk_group import env

LOOPBACK = "127.0.0.1"


def max_log(case):
    return (80 if WIRE_SUITES[case] in ("pcie-minute", *MAINTENANCE) else 24) * 1024 * 1024


def settings(case):
    check(case in WIRE_SUITES, "unexpected trial")
    _, _, rate, route, count, _, _ = case.split("-")
    return rate, route, count


def issue(args, case, *, gap_fd=None, tcp_fd=None):
    rate, route, count = settings(case)
    tls = route in ("tls", "peer", "mtls")
    host = args.host if route in ("peer", "mtls") else LOOPBACK
    auth = ["--tls", host, args.certs / "server-ca.crt", args.certs / "client.crt",
            args.certs / "client.key"] if tls else ["--auth"]
    port = "6380" if route == "direct" else "6502"
    trace = ["--trace-requests"] if WIRE_SUITES[case] == "clock" else []
    seconds = "6" if trace or WIRE_SUITES[case] in ("wire", "nativecheck") else "60"
    binary = "./latency"
    maintenance = WIRE_SUITES[case] in MAINTENANCE
    if maintenance:
        binary = "./latency_scratch"
        trace = ["--trace-requests"] if space_arm(case)["trace"] else []
        if WIRE_SUITES[case] in ("pcie-cache", "pcie-partial"):
            trace.insert(0, "--response-control")
    elif WIRE_SUITES[case] == "pcie-minute":
        binary, trace = "./latency_scratch", ["--trace-requests"]
    elif WIRE_SUITES[case] == "pcie-space" and space_arm(case)["trace"]:
        trace, seconds = ["--trace-requests"], "16"
    window = "--windows-gaps" if WIRE_SUITES[case] == "gaps" or (maintenance and "--trace-requests" in trace) else "--windows"
    if WIRE_SUITES[case] in STREAMING:
        seconds, window = "300", "--windows-stream"
    clients = "20"
    if WIRE_SUITES[case] == "pcie-sockets":
        clients, window = str(space_arm(case)["clients"]), "--windows-stream"
    watch = ["--watch-cpu", "7"] if WIRE_SUITES[case] in WATCHED else []
    if WIRE_SUITES[case] in ADMISSIONS:
        watch.append("--announce-start")
    capture = WIRE_SUITES[case] in OWNER_WATCHED
    if capture:
        watch.append("--watch-origin")
    cpus = "7,10,11" if WIRE_SUITES[case] in WATCHED else "10,11"
    if WIRE_SUITES[case] == "reportcpu":
        cpus = "5,7,10,11"
        watch.extend(["--report-cpu", "5"])
    if args.separate_kernels:
        cpus = "0,1"  # The independent probe keeps CPU 3 on the client host.
    origins = args.queue_origins / (case + ".jsonl") if args.queue_origins else None
    cmd = ["taskset", "-c", cpus, binary, *trace, "--churn-ms", "100", window,
           *(["--queue-origins", origins] if origins else []),
           "--poll-workers", "2", *watch, *auth, port, clients, rate, seconds, count]

    def cpu():
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        return round((usage.ru_utime + usage.ru_stime) * 1e9)
    before, initial = cpu(), retransmits()
    start = time.monotonic_ns()
    # Allow for serial durable preload before the timed schedule.
    limit = 600 if WIRE_SUITES[case] in MULTI else max(90, int(seconds) + 60)
    if WIRE_SUITES[case] in PCIE:
        limit = 360
    if WIRE_SUITES[case] in ADMISSIONS:
        import admission_trial
        result = admission_trial.run(cmd, limit, args, case, gap_fd=gap_fd, tcp_fd=tcp_fd)
    else:
        result = subprocess.run(cmd, stdout=subprocess.PIPE, timeout=limit)
    meta = dict(case=case, route=route, tls=tls, elapsed_ns=time.monotonic_ns() - start,
                client_cpu_ns=cpu() - before, client_retransmits=retransmits() - initial,
                status=result.returncode, size=len(result.stdout))
    check(result.returncode in (0, 3) and 0 < meta["size"] <= max_log(case), "driver failed")
    data = result.stdout
    if origins:
        from queue_origins import inspect_client
        inspect_client(origins, data, int(clients))
    if capture:
        origin, data = extract_origin(data)
        meta.update(size=len(data), origin=origin, domain=clock_domain())
    return meta, data


def greeting(args, case):
    return (case + (" separate" if args.separate_kernels else "") + "\n").encode()


def client(args):
    salt = secrets.token_bytes(32) if args.separate_kernels else None
    # The control socket is separate from all timed connections. It carries
    # a plan name, relative measurements and version numbers. The local
    # owner watch also exchanges a transient clock identity and origin.
    for case in wire_order(args.suite):
        if settings(case)[1] not in ("peer", "mtls"):
            continue
        with ExitStack() as stack:
            link = channel(args, stack, 0)
            stream = stack.enter_context(link.makefile("rb"))
            check(stream.readline(128) == greeting(args, case), "plan mismatch")
            if args.separate_kernels:
                wire_hosts.announce(link, stream, salt)
            if args.suite in OWNER_WATCHED:
                link.sendall(f"{clock_domain()} {time.monotonic_ns()}\n".encode())
                check(stream.readline(16) == b"READY\n", "clock preflight failed")
            try:
                with socket.create_connection((args.host, 6380), timeout=1):
                    raise ValueError("plaintext database reachable on the network")
            except (ConnectionRefusedError, TimeoutError):
                pass
            gap_fd = tcp_fd = None
            if args.request_gaps and space_arm(case)["trace"]:
                import request_gaps
                gap_fd = stack.enter_context(request_gaps.record())
                if args.request_tcp:
                    import request_tcp
                    tcp_fd = stack.enter_context(request_tcp.record())
            meta, data = issue(args, case, gap_fd=gap_fd, tcp_fd=tcp_fd)
            link.sendall(json.dumps(meta).encode() + b"\n" + data)
            check(stream.readline(16) == b"OK\n", "incomplete transfer")
            if gap_fd is not None:
                request_gaps.save(args.request_gaps/(case+".bin"), gap_fd, data)
            if tcp_fd is not None:
                request_tcp.save(args.request_gaps/(case+".tcp"), tcp_fd, data)
            print("sent", case, flush=True)


def proxy_state(stats, px):
    config = proxy_settings(stats)
    tasks = {}
    for task in Path(f"/proc/{px.pid}/task").iterdir():
        cpus = os.sched_getaffinity(int(task.name))
        check(len(cpus) == 1, "unpinned proxy thread")
        cpu = cpus.pop()
        check(cpu not in tasks, "shared proxy CPU")
        tasks[cpu] = (task.name, list(map(int, (task/"schedstat").read_text().split())))
    return config, tasks


def proxy_delta(before, after):
    config, baseline = before
    current, tasks = after
    check(config == current and baseline.keys() == tasks.keys(), "changed proxy setup")
    workers = []
    for cpu in sorted(tasks):
        tid, counters = tasks[cpu]
        old_tid, old = baseline[cpu]
        check(tid == old_tid and len(counters) == len(old) == 3, "proxy thread changed")
        run, wait, slices = (b-a for a, b in zip(old, counters))
        workers.append(dict(cpu=cpu, run_ns=run, wait_ns=wait, slices=slices))
    return dict(threads=config["Nbthread"], busy=config["BusyPolling"], workers=workers)


def proxy(args, stack, route, work, path):
    case = path.name
    stats = work / "stats"
    cfg = (ROOT / "deploy/haproxy.cfg").read_text().replace(
        "global\n", f"global\n    stats socket {stats} mode 600 level user\n")
    host = args.host if route == "peer" else LOOPBACK
    cpus = "5" if WIRE_SUITES[case] == "turnover" else "3"
    if WIRE_SUITES[case] in PROFILED:
        mode = proxy_mode(case)
        workers = "    nbthread " + mode[-1] + "\n"
        if mode.endswith("2"):
            cpus = "3,5"
            workers += "    cpu-map auto:1/1-2 3 5\n"
        if mode.startswith("poll"):
            workers += "    busy-polling\n"
        cfg = cfg.replace("global\n", "global\n" + workers)
    if route == "proxy":
        # The plaintext control can never bind a nonlocal interface.
        cfg = "\n".join("    bind 127.0.0.1:6502" if line.strip().startswith("bind ") else line
                        for line in cfg.splitlines()) + "\n"
    if WIRE_SUITES[case] == "clock":
        cfg = cfg.replace("global\n", "global\n    lua-load /src/ci/proxy_clock.lua\n")
        cfg = cfg.replace("frontend towerdb_tls\n", "frontend towerdb_tls\n    filter lua.tower_clock\n")
    (work / "proxy.cfg").write_text(cfg)
    config = dict(os.environ, TOWER_TLS_LISTEN=f"{socket.gethostbyname(host)}:6502",
                  TOWER_LOCAL_PORT="6380", TOWER_SERVER_PEM=str(args.certs / "server.pem"),
                  TOWER_CLIENT_CA=str(args.certs / "client-ca.crt"))
    if WIRE_SUITES[case] == "clock":
        config.update(TOWER_PROXY_TRACE=str(path/"clock"), LUA_CPATH="/tmp/towerdb-profile/?.so")
    px = stack.enter_context(process(["taskset", "-c", cpus, "haproxy", "-db", "-f",
                                      work / "proxy.cfg"], proxy=True, env=config))
    # A readiness connection would add a 22nd session in the plaintext control.
    deadline = time.monotonic() + 10
    while True:
        check(px.poll() is None and time.monotonic() < deadline, "proxy startup")
        try:
            check(backend_stats(stats)["stot"] == 0, "proxy already used")
            return px, stats
        except (FileNotFoundError, ConnectionRefusedError):
            time.sleep(.025)


def measure(args, path, db):
    case = path.name
    _, route, _ = settings(case)
    with tempfile.TemporaryDirectory() as name, ExitStack() as stack:
        px = None
        if route not in ("direct", "mtls"):
            px, stats = proxy(args, stack, route, Path(name), path)
        if route in ("peer", "mtls"):
            link = channel(args, stack, 0)
            stream = stack.enter_context(link.makefile("rb"))
        if px and WIRE_SUITES[case] in PROFILED:
            snapshot = proxy_state(stats, px)
        initial = retransmits()
        t0, p0 = ticks(db), ticks(px) if px else 0
        start = time.monotonic_ns()
        if route in ("peer", "mtls"):
            if WIRE_SUITES[case] in (*STREAMING, *PCIE):
                link.settimeout(630 if WIRE_SUITES[case] in MULTI else 390)
            link.sendall(greeting(args, case))
            if args.separate_kernels:
                kernels = wire_hosts.preflight(link, stream)
            if WIRE_SUITES[case] in OWNER_WATCHED:
                remote, sample = stream.readline(128).decode().split()
                check_clock(clock_domain(), remote, start, int(sample), time.monotonic_ns())
                link.sendall(b"READY\n")
            meta = json.loads(stream.readline(1024))
            check(0 < meta["size"] <= max_log(case) and meta["case"] == case and
                  meta["route"] == route and meta["tls"] is True, "bad client response")
            data = stream.read(meta["size"])
            check(len(data) == meta["size"], "short client log")
            link.sendall(b"OK\n")
        else:
            meta, data = issue(args, case)
        elapsed = time.monotonic_ns() - start
        # Both intervals include preload. On the remote path the server
        # interval also includes the control exchange and compact client log.
        row = dict(case=case, status=meta["status"], elapsed_ns=meta["elapsed_ns"],
                   client_cpu_ns=meta["client_cpu_ns"], client_retransmits=meta["client_retransmits"],
                   server_retransmits=retransmits() - initial, server_elapsed_ns=elapsed,
                   ticks=ticks(db)-t0, hz=os.sysconf("SC_CLK_TCK"), route=route, tls=meta["tls"],
                   proxy_ticks=ticks(px)-p0 if px else 0)
        if args.separate_kernels:
            row["kernels"] = kernels
        if WIRE_SUITES[case] in OWNER_WATCHED:
            check_clock(clock_domain(), meta["domain"], start, meta["origin"],
                        start + elapsed - 300_000_000_000)
            row["_origin"] = meta["origin"]
            if WIRE_SUITES[case] in TARGET_WATCHED:
                from target_watch import mark_origin
                mark_origin(meta["origin"])
        if px:
            row["backend"] = backend_stats(stats)
        if px and WIRE_SUITES[case] in PROFILED:
            row["proxy"] = proxy_delta(snapshot, proxy_state(stats, px))
        (path / "client").write_bytes(data)
        return row


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role", choices=("order", "client", "server"))
    cli.add_argument("host", nargs="?")
    cli.add_argument("certs", type=Path, nargs="?")
    cli.add_argument("output", type=Path, nargs="?")
    cli.add_argument("--separate-kernels", action="store_true")
    cli.add_argument("--queue-origins", type=Path, help="new client-side directory for per-connection queue evidence")
    cli.add_argument("--request-gaps", type=Path, help="new client-side directory for traced SSD polling gaps")
    cli.add_argument("--request-tcp", action="store_true", help="also bracket each traced request with TCP_INFO")
    cli.add_argument("--reply-tcp", action="store_true", help="sample server TCP_INFO on a traced socket run")
    cli.add_argument("--request-sockets", action="store_true", help="capture server poll and TLS timings")
    cli.add_argument("--publications", action="store_true", help="record all writes and flushes on a traced SSD server")
    cli.add_argument("--scratch-pci", help="explicit BDF for disposable PCIe test slices")
    cli.add_argument("--scratch-rebind", type=Path, help="local fixture hook to reclaim the test controller after SIGKILL")
    wire_arguments(cli)
    args = cli.parse_args()
    if args.queue_origins:
        check(args.role == "client", "queue origin recording is client-side")
    if args.request_tcp:
        check(args.request_gaps and args.suite in ADMISSIONS, "TCP recording needs --request-gaps on the client")
    if args.request_gaps:
        check(args.role == "client" and args.suite in MAINTENANCE and
              any(space_arm(case)["trace"] for case in wire_order(args.suite)),
              "request gaps need a traced SSD client suite")
    if args.reply_tcp:
        check(args.request_sockets, "--reply-tcp needs --request-sockets on the traced server")
    if args.publications or args.request_sockets:
        check(args.role == "server" and args.output and WIRE_SUITES[args.output.name] in MAINTENANCE
              and space_arm(args.output.name).get("trace"), "storage and socket recordings need a traced PCIe server")
    if args.role == "order":
        print(*wire_order(args.suite))
    else:
        check(args.host and args.certs and os.environ.get("TOWER_PASSWORD"), "missing test credentials")
        if args.separate_kernels:
            suite = WIRE_SUITES[args.output.name] if args.role == "server" else args.suite
            wire_hosts.private_endpoint(args.host, suite)
        scratch = None
        if args.role == "server" and WIRE_SUITES[args.output.name] in PCIE:
            import re
            check(args.separate_kernels and re.fullmatch(r"[a-f0-9]{4}:[a-f0-9]{2}:[a-f0-9]{2}\.[0-7]",
                                                          args.scratch_pci or "")
                  and args.scratch_rebind and args.scratch_rebind.is_absolute()
                  and args.scratch_rebind.is_file() and os.access(args.scratch_rebind, os.X_OK)
                  and os.environ.get("TOWER_SCRATCH_SERIAL"), "dedicated controller and reset hook required")
            selection = (space_arm(args.output.name) if WIRE_SUITES[args.output.name] in SPACE else
                         dict(slot=wire_order("pcie").index(args.output.name)+1))
            scratch = dict(pci=args.scratch_pci, serial=os.environ["TOWER_SCRATCH_SERIAL"],
                           rebind=args.scratch_rebind, publications=args.publications, **selection)
        else:
            check(not args.scratch_pci and not args.scratch_rebind, "unexpected PCIe option")
        env["TOWER_PASSWORD"] = os.environ["TOWER_PASSWORD"]
        if args.role == "client":
            if args.queue_origins:
                args.queue_origins.mkdir(mode=0o700)
            if args.request_gaps:
                args.request_gaps.mkdir(mode=0o700)
            client(args)
        else:
            path = args.output
            mtls = (args.host, args.certs) if settings(path.name)[1] == "mtls" else None
            os.sched_setaffinity(0, {9})
            with ExitStack() as stack:
                if args.request_sockets:
                    if args.reply_tcp:
                        from reply_tcp import capture
                    else:
                        from request_delivery import capture
                    scratch = stack.enter_context(capture(path, scratch))
                row = run(path, lambda path, db: measure(args, path, db), mtls=mtls,
                          capture=WIRE_SUITES[path.name] in OWNER_WATCHED, scratch=scratch)
            validate(row)
            stage = "before-target-stop" if WIRE_SUITES[path.name] in TARGET_WATCHED else "verified"
            (path / stage).write_text(json.dumps(row, separators=(",", ":")) + "\n")
            print("verified", path.name, row["GET"]["p99_ns"], row["CAPACITY"]["refused"], flush=True)
