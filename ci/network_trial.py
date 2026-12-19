# SPDX-License-Identifier: BUSL-1.1
"""Compare loopback and two-host clients on an isolated, disposable fixture."""
import argparse
from contextlib import contextmanager, ExitStack
import os
from pathlib import Path
import signal
import socket
import subprocess
import time

import redis

ROOT = Path(__file__).resolve().parents[1]
FIELDS = ("keys", "rejected_commands", "async_gets", "async_commits", "async_writes",
          "overlap_reads", "read_depth", "cache_mib", "cache_page_hits", "cache_page_misses",
          "profile_get", "get_samples", "get_total_p99_ns", "reactor_active_ge250us",
          "reactor_active_max_ns", "checkpoints", "reactor_queue_depth", "hardware_crc32c")


def plan(smoke):
    if smoke:
        return [("direct", "uniform", False), ("local", "hot", False), ("peer", "hot", True)]
    runs = []
    for dist in ("uniform", "hot"):
        for route in ("direct", "local", "peer", "peer", "local", "direct"):
            runs.append((route, dist, False))
    return runs + [("peer", dist, True) for dist in ("uniform", "hot")]


def emit(index, label, *fields):
    print("M6", index, label, *fields, flush=True)


def retransmits():
    lines = Path("/proc/net/snmp").read_text().splitlines()
    header, data = [x.split() for x in lines if x.startswith("Tcp:")]
    return int(data[header.index("RetransSegs")])


def ticks(proc):
    return sum(map(int, Path(f"/proc/{proc.pid}/stat").read_text().split()[13:15]))


@contextmanager
def process(command, *, proxy=False, killed=False, **kwargs):
    proc = subprocess.Popen(command, **kwargs)
    completed = False
    try:
        yield proc
        completed = True
    finally:
        stopping = proc.poll() is None
        if stopping:
            proc.terminate()
            try:
                proc.wait(15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
        if killed and completed and (stopping or proc.returncode != -signal.SIGKILL):
            raise RuntimeError(f"{command[0]} expected a forced stop, got {proc.returncode}")
        if proc.returncode and not killed and not (proxy and stopping and proc.returncode == -signal.SIGTERM):
            raise RuntimeError(f"{command[0]} exited with {proc.returncode}")


def wait_port(host, port, seconds, proc=None):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if proc and proc.poll() is not None:
            raise RuntimeError("process exited before accepting connections")
        try:
            socket.create_connection((host, port), timeout=1).close()
            return
        except (ConnectionRefusedError, TimeoutError):
            time.sleep(.5 if proc is None else .1)
    raise RuntimeError(f"timeout waiting for port {port}")


def driver(args, index, mode, dist, port):
    host = args.host if mode != "direct" else "127.0.0.1"
    auth = ["--auth"]
    options = dict(host=host, port=port, password=os.environ["TOWER_PASSWORD"], socket_timeout=5)
    if mode != "direct":
        ca, cert, key = [str(args.certs / f) for f in ("server-ca.crt", "client.crt", "client.key")]
        auth = ["--tls", host, ca, cert, key]
        options.update(ssl=True, ssl_check_hostname=True, ssl_ca_certs=ca,
                       ssl_certfile=cert, ssl_keyfile=key)
    mix = ["4", "90"] if args.smoke else ["128", "90"]
    load = ["2", "100", "1", "32"] if args.smoke else ["16", "4500", "8", "4096"]
    command = ["taskset", "-c", args.client_cpus, "./latency", *auth, str(port), *load, "8192"]
    if dist == "hot":
        command.extend(mix)
    wait_port(host, port, 1200 if mode == "peer" else 10)
    before = retransmits()
    start = time.monotonic_ns()
    run = subprocess.run(command, timeout=90, text=True, capture_output=True)
    elapsed = time.monotonic_ns() - start
    if run.returncode:
        raise RuntimeError("latency failed: " + run.stderr[-250:])
    emit(index, "DRIVER", f"elapsed_ns={elapsed}", f"retrans={retransmits() - before}")
    for line in run.stdout.splitlines():
        emit(index, line)
    # A distinct completion marker avoids a timing guess on the other host.
    # This SET is outside the schedule and included in server commit counts.
    with redis.Redis(**options) as client:
        if not client.set(f"trial:done:{index}", "1"):
            raise RuntimeError("completion marker failed")


def server(args, index, mode, dist, profile, port):
    emit(index, "CASE", mode, dist, int(profile))
    cmd = ["taskset", "-c", args.server_cpus, "./towerd", "--keys", "8192",
           "--reactor", "--durability", "durable", "--cache-mib", "4"]
    if args.smoke:
        cmd.extend(["--file", str(args.smoke / "fixture"), "--pages", "16384"])
    else:
        cmd.extend(["--nvme-pcie", args.transport, "--read-depth", "8",
                    "--overlap-reads", "--async-writes"])
    if profile:
        cmd.append("--profile-get")
    with ExitStack() as stack:
        db = stack.enter_context(process(cmd))
        wait_port("127.0.0.1", 6380, 120, db)
        control = stack.enter_context(redis.Redis(host="127.0.0.1", port=6380, socket_timeout=5,
                                                   password=os.environ["TOWER_PASSWORD"]))
        if not control.ping():
            raise RuntimeError("server unavailable")
        initial = control.dbsize()
        keys = 32 if args.smoke else 4096
        if initial != (0 if index == 0 else keys + index):
            raise RuntimeError("expected an empty fixture or the previous trial")
        proxy = None
        if mode != "direct":
            ip = socket.gethostbyname(args.host)
            env = dict(os.environ, TOWER_TLS_LISTEN=f"{ip}:{port}", TOWER_LOCAL_PORT="6380",
                       TOWER_SERVER_PEM=str(args.certs / "server.pem"),
                       TOWER_CLIENT_CA=str(args.certs / "client-ca.crt"))
            proxy = stack.enter_context(process(["taskset", "-c", args.proxy_cpu, "haproxy", "-db",
                                                 "-f", ROOT / "deploy/haproxy.cfg"], env=env, proxy=True))
            wait_port(args.host, port, 10, proxy)
        start = time.monotonic_ns()
        before = retransmits()
        db_start, proxy_start = ticks(db), ticks(proxy) if proxy else 0
        if mode != "peer":
            driver(args, index, mode, dist, port)
        deadline = time.monotonic() + 120
        while control.dbsize() != keys + index + 1:
            if time.monotonic() > deadline:
                raise RuntimeError("no completion marker")
            time.sleep(.1)
        elapsed = time.monotonic_ns() - start
        factor = 1e12 / (os.sysconf("SC_CLK_TCK") * elapsed)
        cpu = round(factor * (ticks(db) - db_start))
        px = round(factor * (ticks(proxy) - proxy_start)) if proxy else 0
        info = control.info()
        emit(index, "HOST", f"elapsed_ns={elapsed}", f"server_millicpu={cpu}",
             f"proxy_millicpu={px}", f"retrans={retransmits() - before}")
        emit(index, "INFO", *(f"{name}={info[name]}" for name in FIELDS if name in info))
        if control.get(f"trial:done:{index}") != b"1" or info["rejected_commands"]:
            raise RuntimeError("incomplete trial")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("role", choices=["server", "client"])
    cli.add_argument("host", help="private DNS name present in the server certificate")
    cli.add_argument("certs", type=Path)
    cli.add_argument("--transport", help="dedicated initialized empty SPDK PCIe fixture")
    cli.add_argument("--smoke", type=Path, help="directory for a short file-backed integration test")
    cli.add_argument("--server-cpus", default="0-3")
    cli.add_argument("--client-cpus", default="6-7")
    cli.add_argument("--proxy-cpu", default="4")
    args = cli.parse_args()
    if args.role == "server" and not args.smoke and not args.transport:
        cli.error("specify a disposable --transport or --smoke directory")
    for number, (route, distribution, profiling) in enumerate(plan(args.smoke)):
        port = 6380 if route == "direct" else 6500 + number
        if args.role == "server":
            server(args, number, route, distribution, profiling, port)
        elif route == "peer":
            driver(args, number, route, distribution, port)
    print("M6_COMPLETE", args.role, flush=True)
