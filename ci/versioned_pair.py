# SPDX-License-Identifier: BUSL-1.1
"""Same 85/15 schedule from two kernels, with independent request clocks."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

from desktop_path import ROOT, bridge, digest, published, receive
from durable_report import check


def order(pilot, low=False):
    if pilot:
        return ("macos",)
    return ("macos", "linux", "linux", "macos") if low else ("linux", "macos", "macos", "linux")


def issue(binary, folder, certs, secret, place, port, seconds, rate):
    local = place == "linux"
    affinity = ["taskset", "-c", "10,11"] if local else []
    host = "tower-test" if local else "127.0.0.1"
    cmd = [*affinity, binary, "--trace-requests", "--versioned-capacity", "--windows-gaps",
           "--poll-workers", "2", "--tls", host, certs/"server-ca.crt", certs/"client.crt",
           certs/"client.key", str(port), "16", str(rate), str(seconds), "8192", "8192", "512", "90"]
    with (folder/"raw").open("xb") as f:
        subprocess.run(cmd, stdout=f, check=True, env=dict(os.environ, TOWER_PASSWORD=secret),
                       timeout=6*seconds+60 if not local else seconds+100)


def guest(pilot, low):
    # Imports requiring Linux and the SPDK test utilities stay in the guest.
    sys.path[1:1] = [str(ROOT/"tests"), str(ROOT/"tools")]
    os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
    from desktop_trial import EXCHANGE, event, receive as message
    from expiry_decisions import ROW
    from owner_watch import sealed_recording
    from protect_group import run
    from resume_capacity import env
    from runtime_trial import ticks

    check(platform.system() == "Linux" and Path("/.dockerenv").is_file() and
          socket.gethostname() == "tower-test" and EXCHANGE.is_dir(), "expected isolated Docker fixture")
    os.sched_setaffinity(0, {9})
    seconds = 4 if pilot else 60
    rate = 4000 if low else 16000
    for i, place in enumerate(order(pilot, low), 5 if low else 1):
        name = f"protect-pair-{i}"
        folder = EXCHANGE/name
        event(name, "ready")
        password = message()
        check(re.fullmatch("[a-f0-9]{64}", password), "expected ephemeral test password")
        env["TOWER_PASSWORD"] = password

        def measure(proc):
            for key in ("server-ca.crt", "client.crt", "client.key"):
                shutil.copyfile(root/key, EXCHANGE/key)
                (EXCHANGE/key).chmod(0o600)
            start, cpu = time.monotonic_ns(), ticks(proc)
            event(name, "listening")
            if place == "linux":
                issue(Path.cwd()/"latency", folder, root, password, place, 6502, seconds, rate)
            check(message() == name, "unconfirmed client completion")
            return dict(case=name, status=0, place=place, elapsed_ns=time.monotonic_ns()-start,
                        ticks=ticks(proc)-cpu, hz=os.sysconf("SC_CLK_TCK"),
                        server_binary=digest(Path("towerd_expiry")))

        with tempfile.TemporaryDirectory(dir="/dev/shm") as d, sealed_recording(
                rate*seconds*ROW.size) as fd:
            root = Path(d)
            run(root, folder, True, seconds, paired=SimpleNamespace(fd=fd, measure=measure, rate=rate))
            # After confirmed SIGKILL. A completion marker on every row
            # distinguishes a full recording from an interrupted one.
            with (folder/"server").open("xb") as f:
                for offset in range(0, os.fstat(fd).st_size, 1<<20):
                    f.write(os.pread(fd, 1<<20, offset))
        event(name, "verified")
        check(message() == "next", "lost host driver")


def host(build, out, pilot, low):
    check(platform.system() == "Darwin", "run on macOS with Docker Desktop")
    out.mkdir(mode=0o700)
    mode = "--smoke" if pilot else "--low-guest" if low else "--guest"
    with bridge(build, out, "versioned_pair.py", mode,
                large_tmpfs=True) as (proc, exchange, cid):
        for i, place in enumerate(order(pilot, low), 5 if low else 1):
            name = f"protect-pair-{i}"
            receive(proc, name, "ready")
            port = published(cid.read_text().strip())
            password = secrets.token_hex(32)
            proc.stdin.write(password+"\n")
            proc.stdin.flush()
            receive(proc, name, "listening")
            folder = exchange/name
            binary = (ROOT/"build" if place == "macos" else build)/"latency"
            if place == "macos":
                issue(binary, folder, exchange, password, place, port, 4 if pilot else 60,
                      4000 if low else 16000)
            proc.stdin.write(name+"\n")
            proc.stdin.flush()
            receive(proc, name, "verified")
            row = json.loads((folder/"result").read_text())
            check(row["place"] == place and row["server_binary"] == digest(build/"towerd_expiry"),
                  "unexpected server or client")
            row["client_binary"] = digest(binary)
            (folder/"result").write_text(json.dumps(row, sort_keys=True)+"\n")
            folder.rename(out/name)
            print(name, place, row["checked"], flush=True)
            proc.stdin.write("next\n")
            proc.stdin.flush()


if __name__ == "__main__":
    if sys.argv[1:] in (["--smoke"], ["--guest"], ["--low-guest"]):
        guest(sys.argv[1] == "--smoke",sys.argv[1] == "--low-guest")
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("build", type=Path)
        parser.add_argument("out", type=Path)
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument("--pilot", action="store_true")
        mode.add_argument("--low", action="store_true")
        args = parser.parse_args()
        host(args.build.resolve(), args.out.resolve(), args.pilot, args.low)
