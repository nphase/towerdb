# SPDX-License-Identifier: BUSL-1.1
"""One authenticated loopback control on the isolated RAM namespace of stall.sh."""
import csv
from contextlib import ExitStack
from pathlib import Path
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time

from network_trial import ROOT, process, ticks, wait_port
sys.path.insert(0, str(ROOT / "tests"))
from tls import certificates


def proxy_settings(stats):
    # The stats socket is local to the fixture and read-only. Retain only
    # numeric settings. Never export environment, certificate or session data.
    with socket.socket(socket.AF_UNIX) as control:
        control.settimeout(3)
        control.connect(str(stats))
        control.sendall(b"show info\n")
        with control.makefile() as stream:
            config = {k: int(v) for line in stream for k, _, v in [line.partition(":")]
                      if k in ("Nbthread", "BusyPolling")}
    return config


def backend_stats(path):
    with socket.socket(socket.AF_UNIX) as control:
        control.settimeout(3)
        control.connect(str(path))
        control.sendall(b"show stat\n")
        with control.makefile() as stream:
            for row in csv.DictReader(stream):
                if row["# pxname"] == "local_towerdb" and row["svname"] == "BACKEND":
                    return {name: int(row[name]) for name in ("qmax", "smax", "stot", "econ", "eresp")}
    raise ValueError("missing HAProxy backend")


def run(transport, output):
    kind, dist, route, _ = output.name.split("-")
    trace = ["--trace-requests"] if kind == "trace" else []
    mix = ["128", "90"] if dist == "hot" else []
    cmd = ["taskset", "-c", "0-3", "./towerd", "--nvme-tcp", transport, "--initialize",
           "--reactor", "--keys", "8192", "--read-depth", "8", "--cache-mib", "4",
           "--durability", "durable", "--overlap-reads", "--async-writes", *trace]
    env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(32))
    with tempfile.TemporaryDirectory() as name, ExitStack() as stack:
        root = Path(name)
        log = stack.enter_context((output / "server").open("x"))
        db = stack.enter_context(process(cmd, env=env, stdout=log))
        wait_port("127.0.0.1", 6380, 60, db)
        port, auth, proxy = "6380", ["--auth"], None
        if route in ("proxy", "tls"):
            port = "6500"
            stats = root / "stats"
            cfg = (ROOT / "deploy/haproxy.cfg").read_text().replace(
                "global\n", f"global\n    stats socket {stats} mode 600 level user\n")
            if route == "tls":
                certificates(root)
                auth = ["--tls", "127.0.0.1", root / "server-ca.crt", root / "client.crt", root / "client.key"]
            else:
                # The plaintext control can only bind to loopback inside the test container.
                cfg = "\n".join("    bind 127.0.0.1:6500" if line.strip().startswith("bind ") else line
                                for line in cfg.splitlines()) + "\n"
            (root / "proxy.cfg").write_text(cfg)
            settings = dict(os.environ, TOWER_TLS_LISTEN="127.0.0.1:6500", TOWER_LOCAL_PORT="6380",
                            TOWER_SERVER_PEM=str(root / "server.pem"), TOWER_CLIENT_CA=str(root / "client-ca.crt"))
            proxy = stack.enter_context(process(["taskset", "-c", "4", "haproxy", "-db", "-f",
                                                  root / "proxy.cfg"], proxy=True, env=settings))
            wait_port("127.0.0.1", 6500, 10, proxy)
        elif route != "direct":
            raise ValueError("unknown control")
        with (output / "client").open("x") as client:
            start = time.monotonic_ns()
            db_start, px_start = ticks(db), ticks(proxy) if proxy else 0
            client_trace = ["--trace-loopback"] if trace else []
            subprocess.run(["taskset", "-c", "6-7", "./latency", *client_trace, *auth, port, "16", "4500", "8",
                            "4096", "8192", *mix], env=env, stdout=client, check=True, timeout=90)
            elapsed = time.monotonic_ns() - start
            factor = 1e12 / (os.sysconf("SC_CLK_TCK") * elapsed)
            counts = dict(server_millicpu=round(factor * (ticks(db) - db_start)),
                          proxy_millicpu=round(factor * (ticks(proxy) - px_start)) if proxy else 0)
        if proxy:
            counts.update(backend_stats(stats))
        text = subprocess.check_output(["redis-cli", "-p", "6380", "INFO"], text=True,
                                       env=dict(os.environ, REDISCLI_AUTH=env["TOWER_PASSWORD"]), timeout=5)
        if "rejected_commands:0\n" not in text or "keys:4096\n" not in text:
            raise RuntimeError("server totals")
        (output / "info").write_text(text + "\n" + "".join(f"{k}:{v}\n" for k, v in counts.items()))
        print(output.name, counts, flush=True)


if __name__ == "__main__":
    run("trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:nqn.2025-01.io.towerdb:stall",
        Path(sys.argv[1]))
