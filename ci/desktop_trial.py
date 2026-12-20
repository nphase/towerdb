# SPDX-License-Identifier: BUSL-1.1
"""Guest side of desktop_path.py. Only run in the disposable Linux container."""
from contextlib import contextmanager
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import platform
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from desktop_path import ROOT, SESSIONS, cases, check_recovery, digest, issue
from durable_report import check
from resume_capacity import NQN, TRANSPORT, certificates, env, kill, serve
from proxy_trial import backend_stats, process
from fill_report import read
from stream_check import verify

EXCHANGE = Path("/exchange")
FLAGS = ("--ring", "--ring-start-pct", "93", "--work-budgets", "--group-sets", "8",
         "--async-reclaim", "--coalesce-reclaim", "--async-probes", "--resume-gets", "queued",
         "--pace-groups", "--expiry-budget", "8", "--async-expiry", "--scale-reclaim", "--pack-reclaim")
FIELDS = ("durability", "shards", "reactor", "keys", "checkpoints", "async_gets", "async_commits",
          "rejected_commands", "storage_refusals", "commit_generations", "pages_written", "pages_read",
          "cache_mib", "async_writes", "async_reclaim", "group_sets", "ring", "ring_start_pct",
          "work_budgets", "pack_reclaim", "async_expiry", "pages_per_shard", "key_limit_per_shard")


def event(case, name, **details):
    print(json.dumps(dict(case=case, event=name, **details), separators=(",", ":")), flush=True)


def receive():
    line = sys.stdin.readline(128)
    check(line.endswith("\n"), "desktop driver disconnected")
    return line.rstrip("\n")


@contextmanager
def ram(root, *, read_fd=None, delay=False):
    # No PCI access, device mounts or non-loopback transport listeners.
    sock = root/"rpc.sock"
    def rpc(*args):
        return subprocess.check_output(["/opt/spdk/scripts/rpc.py", "-s", sock, *args], timeout=15)

    def media():
        devices = json.loads(rpc("bdev_get_iostat"))["bdevs"]
        check(len(devices) == 1 and devices[0]["name"] == "scratch", "unexpected backing store")
        return devices[0]["bytes_written"]

    target = ["/opt/spdk/build/bin/nvmf_tgt", "--no-pci", "--no-huge", "-r", sock,
              "-s", "1024", "-m", "0x2"]
    files = ()
    if read_fd is not None:
        target = ["./tower_reads", sock, str(read_fd), "delay" if delay else "plain"]
        files = (read_fd,)
    with subprocess.Popen(target, stdout=sys.stderr, pass_fds=files) as proc:
        try:
            until = time.monotonic() + 15
            while not sock.is_socket():
                check(proc.poll() is None and time.monotonic() < until, "SPDK startup")
                time.sleep(.05)
            rpc("nvmf_create_transport", "-t", "TCP")
            rpc("bdev_malloc_create", "-b", "scratch", "64", "4096")
            rpc("nvmf_create_subsystem", NQN, "-a", "-s", "TOWER0001")
            rpc("nvmf_subsystem_add_ns", NQN, "scratch")
            rpc("nvmf_subsystem_add_listener", NQN, "-t", "tcp", "-a", "127.0.0.1", "-s", "4420")
            check(media() == 0 and os.sched_getaffinity(proc.pid) == {1}, "dirty namespace or wrong CPU")
            yield media
        finally:
            if proc.poll() is None:
                kill(proc)


@contextmanager
def proxy(root, local):
    stats = local/"stats"
    cfg = local/"proxy.cfg"
    config = (ROOT/"deploy/haproxy.cfg").read_text().replace("global\n",
        f"global\n    stats socket {stats} mode 600 level user\n    nbthread 1\n    busy-polling\n")
    cfg.write_text(config)
    ip = socket.gethostbyname("tower-test")
    check(any(IPv4Address(ip) in IPv4Network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")),
          "expected guest test interface")
    settings = dict(os.environ, TOWER_TLS_LISTEN=f"{ip}:6502", TOWER_LOCAL_PORT="6380",
                    TOWER_SERVER_PEM=str(root/"server.pem"), TOWER_CLIENT_CA=str(root/"client-ca.crt"))
    with process(["taskset", "-c", "3", "haproxy", "-db", "-f", cfg],
                 stdout=sys.stderr, env=settings, proxy=True) as proc:
        until = time.monotonic() + 10
        while True:
            check(proc.poll() is None and time.monotonic() < until, "proxy startup")
            try:
                check(backend_stats(stats)["stot"] == 0, "unexpected proxy connection")
                break
            except (FileNotFoundError, ConnectionRefusedError):
                time.sleep(.025)
        check(os.sched_getaffinity(proc.pid) == {3}, "wrong proxy CPU")
        yield stats


def run(root, case, place, engine, seconds):
    other = "native" if engine == "seastar" else "seastar"
    local = root/case
    local.mkdir()
    with ram(local) as media:
        event(case, "ready")
        secret = receive()
        check(re.fullmatch("[0-9a-f]{64}", secret), "invalid ephemeral credential")
        env["TOWER_PASSWORD"] = secret
        with serve(1, "--initialize", *FLAGS, seastar=engine == "seastar", allowed=(2,)) as (proc, client):
            base = client.info()
            check(base["keys"] == 0 and base["checkpoints"] == 0, "unexpected initial contents")
            with proxy(root, local) as stats:
                event(case, "listening")
                check(receive() == case, "incorrect trial")
                if place == "linux":
                    issue(Path.cwd()/"latency", root, 6502, seconds, EXCHANGE/case, secret, guest=True)
                proxy_stats = backend_stats(stats)
                check(proxy_stats["stot"] == SESSIONS and not proxy_stats["econ"] and not proxy_stats["eresp"],
                      f"unexpected proxy session count or errors {proxy_stats}")
            info = client.info()
            kill(proc)
        written = media()
        raw = subprocess.check_output(["taskset", "-c", "2", "./towerctl", "verify-tcp",
                                       TRANSPORT, "1", "8192"], timeout=45)
        check(media() == written and raw.startswith(b"owner=0 format=TOWERR02 "),
              "offline replay changed the source or found another format")
        offline = {k: int(v) for k, v in (f.split("=") for f in raw.decode().split()[2:])}
        shutil.copyfile(EXCHANGE/case, local/"client")
        (local/"result").write_text(json.dumps(dict(case=case, status=0)))
        result = read(local)
        del result["VERSIONS"]  # verify() checks the full ledger and returns its digest.
        with serve(1, "--ring", "--ring-start-pct", "93", "--expiry-budget", "1",
                   seastar=other == "seastar", allowed=(2,)) as (_, client):
            recovery = verify(local/"client", client)
            state = client.info()
            reopened = state["commit_generations"]
        extra = media() - written
        activity = {k: state[k] for k in ("pages_written", "checkpoints", "async_commits",
                                          "ring_start_pct", "reactor_expired", "ring_relocated_pages",
                                          "keys", "expiry_budget")}
        print("recovery activity", extra, activity, "generations", reopened-info["commit_generations"],
              file=sys.stderr)
        check(offline["generation"] >= info["commit_generations"], "lost committed generation")
        check_recovery(activity, offline, reopened, extra)
        return dict(**result, system=platform.system(), engine=engine, restored_with=other,
                    server_binary=digest(Path("towerd_seastar" if engine == "seastar" else "towerd")),
                    proxy=proxy_stats, recovery=recovery, written=written, reopened=reopened,
                    recovery_bytes=extra, activity=activity, offline=offline,
                    cpus=dict(target=1, server=2, proxy=3),
                    end={k: info[k] for k in FIELDS})


if __name__ == "__main__":
    check(platform.system() == "Linux" and socket.gethostname() == "tower-test"
          and Path("/.dockerenv").exists() and EXCHANGE.is_dir(), "expected disposable Linux guest")
    duration = int(sys.argv[1])
    check(duration in (12, 60), "unsupported duration")
    os.sched_setaffinity(0, {9})
    with tempfile.TemporaryDirectory() as d:
        folder = Path(d)
        certificates(folder)
        for name in ("server-ca.crt", "client.crt", "client.key"):
            shutil.copyfile(folder/name, EXCHANGE/name)
            (EXCHANGE/name).chmod(0o600)
        for name, location, runtime in cases(duration):
            row = run(folder, name, location, runtime, duration)
            event(name, "verified", row=row)
            check(receive() == "next", "missing acknowledgement")
