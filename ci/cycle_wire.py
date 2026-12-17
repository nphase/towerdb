# SPDX-License-Identifier: BUSL-1.1
"""Compare four routes without joining absolute timestamps from separate hosts."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import resource
import socket
import subprocess
import tempfile
import time

from cycle_report import WIRE_SUITES, validate, wire_arguments, wire_order
from cycle_trial import run
from durable_report import check
from network_trial import ROOT, process, retransmits, ticks
from peer_trial import channel
from proxy_trial import backend_stats
from spdk_group import env

MAX_LOG = 8 * 1024 * 1024
LOOPBACK = "127.0.0.1"


def settings(case):
    check(case in WIRE_SUITES, "unexpected trial")
    _, _, rate, route, count, _, _ = case.split("-")
    return rate, route, count


def issue(args, case):
    rate, route, count = settings(case)
    tls = route in ("tls", "peer")
    host = args.host if route == "peer" else LOOPBACK
    auth = ["--tls", host, args.certs / "server-ca.crt", args.certs / "client.crt",
            args.certs / "client.key"] if tls else ["--auth"]
    port = "6380" if route == "direct" else "6502"
    trace = ["--trace-requests"] if WIRE_SUITES[case] == "clock" else []
    seconds = "6" if trace or WIRE_SUITES[case] == "wire" else "60"
    window = "--windows-gaps" if WIRE_SUITES[case] == "gaps" else "--windows"
    cmd = ["taskset", "-c", "10,11", "./latency", *trace, "--churn-ms", "100", window,
           "--poll-workers", "2", *auth, port, "20", rate, seconds, count]

    def cpu():
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        return round((usage.ru_utime + usage.ru_stime) * 1e9)
    before, initial = cpu(), retransmits()
    start = time.monotonic_ns()
    result = subprocess.run(cmd, stdout=subprocess.PIPE, timeout=90)
    meta = dict(case=case, route=route, tls=tls, elapsed_ns=time.monotonic_ns() - start,
                client_cpu_ns=cpu() - before, client_retransmits=retransmits() - initial,
                status=result.returncode, size=len(result.stdout))
    check(result.returncode in (0, 3) and 0 < meta["size"] <= MAX_LOG, "driver failed")
    return meta, result.stdout


def client(args):
    # The control socket is separate from all timed connections. It carries
    # only a plan name, relative measurements and version numbers.
    for case in wire_order(args.suite):
        if settings(case)[1] != "peer":
            continue
        with ExitStack() as stack:
            link = channel(args, stack, 0)
            stream = stack.enter_context(link.makefile("rb"))
            check(stream.readline(128) == (case + "\n").encode(), "plan mismatch")
            try:
                with socket.create_connection((args.host, 6380), timeout=1):
                    raise ValueError("plaintext database reachable on the network")
            except (ConnectionRefusedError, TimeoutError):
                pass
            meta, data = issue(args, case)
            link.sendall(json.dumps(meta).encode() + b"\n" + data)
            check(stream.readline(16) == b"OK\n", "incomplete transfer")
            print("sent", case, flush=True)


def proxy_state(stats, px):
    # The stats socket is local to the fixture and read-only. Retain only
    # numeric settings. Never export environment, certificate or session data.
    with socket.socket(socket.AF_UNIX) as control:
        control.settimeout(3)
        control.connect(str(stats))
        control.sendall(b"show info\n")
        with control.makefile() as stream:
            config = {k: int(v) for line in stream for k, _, v in [line.partition(":")]
                      if k in ("Nbthread", "BusyPolling")}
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
    cpus = "3"
    if WIRE_SUITES[case] in ("proxy", "clock"):
        mode = case.split("-")[1].removeprefix("clock")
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
        if route != "direct":
            px, stats = proxy(args, stack, route, Path(name), path)
        if route == "peer":
            link = channel(args, stack, 0)
            stream = stack.enter_context(link.makefile("rb"))
        if WIRE_SUITES[case] in ("proxy", "clock"):
            snapshot = proxy_state(stats, px)
        initial = retransmits()
        t0, p0 = ticks(db), ticks(px) if px else 0
        start = time.monotonic_ns()
        if route == "peer":
            link.sendall((case + "\n").encode())
            meta = json.loads(stream.readline(1024))
            check(0 < meta["size"] <= MAX_LOG and meta["case"] == case and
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
        if px:
            row["backend"] = backend_stats(stats)
        if WIRE_SUITES[case] in ("proxy", "clock"):
            row["proxy"] = proxy_delta(snapshot, proxy_state(stats, px))
        (path / "client").write_bytes(data)
        return row


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role", choices=("order", "client", "server"))
    cli.add_argument("host", nargs="?")
    cli.add_argument("certs", type=Path, nargs="?")
    cli.add_argument("output", type=Path, nargs="?")
    wire_arguments(cli)
    args = cli.parse_args()
    if args.role == "order":
        print(*wire_order(args.suite))
    else:
        check(args.host and args.certs and os.environ.get("TOWER_PASSWORD"), "missing test credentials")
        env["TOWER_PASSWORD"] = os.environ["TOWER_PASSWORD"]
        if args.role == "client":
            client(args)
        else:
            path = args.output
            settings(path.name)
            os.sched_setaffinity(0, {9})
            row = run(path, lambda path, db: measure(args, path, db))
            validate(row)
            (path / "verified").write_text(json.dumps(row, separators=(",", ":")) + "\n")
            print("verified", path.name, row["GET"]["p99_ns"], row["CAPACITY"]["refused"], flush=True)
