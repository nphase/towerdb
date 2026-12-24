# SPDX-License-Identifier: BUSL-1.1
"""Compare macOS and Linux clients of the same isolated Linux service on one computer."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import select
import subprocess
import sys
import tempfile

from durable_report import check

ROOT = Path(__file__).resolve().parents[1]
COUNT = 4100
RATE = 4500
SESSIONS = 1 + 8 + 20  # Control, parallel preload, timed workload.
ORDER = [("linux", "native"), ("linux", "seastar"), ("macos", "seastar"), ("macos", "native")]


def check_recovery(a, offline, reopened, extra):
    # The recovery server can only run synchronous maintenance. A budget
    # of one TTL candidate permits at most one tombstone per commit. An
    # already expired value retired by the cleaner needs no tombstone.
    tombstones = reopened - offline["generation"] - a["checkpoints"]
    check(a["async_commits"] == 0 and a["ring_start_pct"] == 93 and a["expiry_budget"] == 1
          and min(a.values()) >= 0 and a["keys"] + a["reactor_expired"] == offline["indexed"]
          and 0 <= tombstones <= a["reactor_expired"]
          and (a["checkpoints"] or tombstones == a["reactor_expired"])
          and a["pages_written"] == a["ring_relocated_pages"] + a["checkpoints"] + 2*tombstones
          and extra == 4096*a["pages_written"], "unaccounted writes on recovery")


def cases(seconds):
    check(seconds in (12, 60), "unsupported duration")
    order = [("macos", "seastar")] if seconds == 12 else ORDER + ORDER[::-1]
    return [(f"cycle-desktop-{i}-{place}-{engine}", place, engine)
            for i, (place, engine) in enumerate(order, 1)]


def digest(binary):
    return hashlib.sha256(binary.read_bytes()).hexdigest()


def issue(binary, root, port, seconds, output, password, *, guest):
    cmd = ["taskset", "-c", "10,11"] if guest else []
    host = "tower-test" if guest else "127.0.0.1"
    cmd.extend([binary, "--churn-ms", "100", "--preload-msetnx", "1",
                "--windows-stream", "--poll-workers", "2", "--tls", host,
                root/"server-ca.crt", root/"client.crt", root/"client.key",
                str(port), "20", str(RATE), str(seconds), str(COUNT)])
    with output.open("xb") as log:
        proc = subprocess.run(cmd, stdout=log, timeout=seconds+120,
                              env=dict(os.environ, TOWER_PASSWORD=password))
    check(proc.returncode == 0, f"client exit {proc.returncode} on {host}")


def published(cid):
    check(re.fullmatch("[0-9a-f]{64}", cid), "invalid container ID")
    mapping = subprocess.check_output(["docker", "port", cid, "6502/tcp"], text=True).strip()
    match = re.fullmatch(r"127\.0\.0\.1:([1-9]\d{0,4})", mapping)
    check(match and int(match[1]) <= 65535, "expected one loopback-only TLS mapping")
    return int(match[1])


def receive(proc, name, event):
    check(select.select([proc.stdout], [], [], 180)[0], "no response from storage fixture")
    line = proc.stdout.readline()
    check(line and line.endswith("\n"), "lost storage fixture")
    msg = json.loads(line)
    check(msg.get("case") == name and msg.get("event") == event, "unexpected fixture step")
    return msg


@contextmanager
def bridge(build, out, script, argument, *, large_tmpfs=False):
    """Expose just an ephemeral TLS port on host loopback for one guest fixture."""
    with tempfile.TemporaryDirectory(dir=out) as name:
        private = Path(name)
        exchange = private/"exchange"
        exchange.mkdir(mode=0o700)
        cidfile = private/"cid"
        # Only the test TLS endpoint is published. RPC, plaintext and NVMe/TCP
        # stay on the guest loopback. Keep the CA signing keys in the guest.
        cmd = ["docker", "run", "--rm", "--init", "-i", "--network", "bridge",
               *(["--shm-size=2g"] if large_tmpfs else []),
               "--hostname", "tower-test", "--cidfile", cidfile,
               "--publish", "127.0.0.1::6502", "-v", f"{ROOT}:/src:ro", "-v", f"{build}:/bin-test:ro",
               "-v", f"{exchange}:/exchange", "-w", "/bin-test",
               "-e", "LD_LIBRARY_PATH=/opt/spdk/dpdk/build/lib",
               "towerdb-allocator", "python3", "-B", f"/src/ci/{script}", argument]
        with subprocess.Popen(cmd, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
            try:
                yield proc, exchange, cidfile
                check(proc.wait(15) == 0, "storage fixture failed")
            finally:
                proc.stdin.close()
                if proc.poll() is None:
                    # Closing the input lets the fixture's context managers stop
                    # the test processes. Only stop this run's container on timeout.
                    try:
                        proc.wait(20)
                    except subprocess.TimeoutExpired:
                        cid = cidfile.read_text().strip()
                        check(re.fullmatch("[0-9a-f]{64}", cid), "invalid container ID")
                        subprocess.run(["docker", "stop", "-t", "5", cid], timeout=20, check=True)


def run(build, client, out, seconds):
    check(platform.system() == "Darwin", "run the desktop client from macOS")
    check(all((build/x).is_file() for x in ("towerd", "towerd_seastar", "latency", "towerctl"))
          and client.is_file(), "build both runtimes, clients and towerctl first")
    out.mkdir()
    with bridge(build, out, "desktop_trial.py", str(seconds)) as (proc, exchange, cidfile):
        for case, place, _ in cases(seconds):
            receive(proc, case, "ready")
            port = published(cidfile.read_text().strip())
            password = secrets.token_hex(32)
            proc.stdin.write(password + "\n")
            proc.stdin.flush()
            receive(proc, case, "listening")
            if place == "macos":
                issue(client, exchange, port, seconds, exchange/case, password, guest=False)
            proc.stdin.write(case + "\n")
            proc.stdin.flush()
            result = receive(proc, case, "verified")["row"]
            result["client_system"] = platform.system() if place == "macos" else result["system"]
            result["client_binary"] = digest(client if place == "macos" else build/"latency")
            result["client_log"] = digest(exchange/case)
            (exchange/case).rename(out/case)
            with (out/"runs.jsonl").open("a") as log:
                log.write(json.dumps(result, separators=(",", ":"))+"\n")
            print(case, result["GET"]["p99_ns"], result["recovery"]["checked"], flush=True)
            proc.stdin.write("next\n")
            proc.stdin.flush()


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("build", type=Path, help="directory with the four Linux binaries")
    cli.add_argument("output", type=Path, help="new directory for client logs and results")
    cli.add_argument("--client", type=Path, default=ROOT/"build/latency")
    cli.add_argument("--pilot", action="store_true", help="one short cross-kernel Seastar check")
    args = cli.parse_args()
    run(args.build.resolve(), args.client.resolve(), args.output.resolve(), 12 if args.pilot else 60)
