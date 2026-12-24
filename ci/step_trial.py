# SPDX-License-Identifier: BUSL-1.1
"""Compare the client inside the Linux guest and across the desktop TLS port."""
import argparse
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import platform
import re
import secrets
import select
import shutil
import subprocess
import sys
import tempfile

from desktop_path import ROOT, bridge, digest, published, receive
from durable_report import check

RATE, SECONDS, KEYS = 16000, 12, 7820
LIMIT = 250000


def cases(pilot):
    order = [("linux", "plain"), ("macos", "plain"), ("macos", "steps"),
             ("linux", "steps"), ("linux", "clock"), ("macos", "clock")]
    if pilot:
        order = order[-2:]
    else:
        order += order[::-1]
    return [(f"cycle-steps-{i}-{place}-{mode}", place, mode)
            for i, (place, mode) in enumerate(order, 1)]


def issue(folder, certs, binary, port, secret, place, mode, *, host=None, announce=False, arrival_fd=None):
    local = place == "linux"
    cmd = ["taskset", "-c", "10,11"] if local else []
    cmd.append(binary)
    if mode != "plain":
        cmd.append("--trace-requests")
    cmd.extend(["--churn-ms", "100", "--windows-gaps", "--poll-workers", "2"])
    if announce or mode != "plain":
        cmd.append("--announce-start")
    cmd.extend(["--tls", host or ("tower-test" if local else "127.0.0.1"),
                certs/"server-ca.crt", certs/"client.crt", certs/"client.key",
                str(port), "20", str(RATE), str(SECONDS), str(KEYS)])
    with (folder/"client").open("xb") as log:
        env = dict(os.environ, TOWER_PASSWORD=secret)
        if arrival_fd is not None:
            check(local and mode == "arrivals" and host == "127.0.0.1", "unexpected clock client")
            env["TOWER_TEST_SOCKET_FD"] = str(arrival_fd)
        proc = subprocess.run(cmd, stdout=log, env=env, timeout=145,
                              pass_fds=(arrival_fd,) if arrival_fd is not None else ())
        check(proc.returncode == 0, f"client exit {proc.returncode} on {place}")


def witness():
    """Observe an otherwise unused guest CPU without touching a TowerDB socket."""
    from guest_accounting import snap, throttle
    os.sched_setaffinity(0, {12})
    before = throttle()
    marks, gaps = 0, []
    print("ready", flush=True)
    first = prior = snap()
    prev = snap()
    end = first[0]+180*10**9
    while prev[4] < end:
        current = snap()
        marks += 1
        if current[4]-prev[4] >= LIMIT:
            gaps.append((prior, prev, current, snap()))
        prior, prev = prev, current
        if not marks%2048 and select.select([sys.stdin], [], [], 0)[0]:
            break
    print(json.dumps(dict(cpu=12, first=first, last=prev, marks=marks, gaps=gaps,
                          before=before, after=throttle()), separators=(",", ":")))


@contextmanager
def observe(folder):
    with (folder/"witness").open("xb") as output:
        with subprocess.Popen([sys.executable, "-B", __file__, "--witness"],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
            try:
                check(select.select([proc.stdout], [], [], 10)[0] and proc.stdout.readline() == b"ready\n",
                      "clock failed to start")
                yield
            finally:
                data, _ = proc.communicate(input=b"done\n", timeout=15)
                check(proc.returncode == 0, "clock failed")
                output.write(data)


def trial(root, case, place, mode):
    from allocator_trial import OPTIONS
    from cycle_trial import recover
    from desktop_trial import EXCHANGE, event, ram, receive as message
    from expiry_decisions import ROW
    from owner_watch import recorder, sealed_recording
    from resume_capacity import env, kill, serve
    from group_probe_trial import capture_stopped
    folder = EXCHANGE/case
    folder.mkdir()
    temp = root/case
    temp.mkdir()
    options = list(OPTIONS)
    options[options.index("--ring-start-pct")+1] = "93"
    options.extend(["--scale-reclaim", "--pack-reclaim"])
    with ram(temp) as media, ExitStack() as stack:
        event(case, "ready")
        secret = message()
        check(re.fullmatch("[0-9a-f]{64}", secret), "invalid ephemeral credential")
        env["TOWER_PASSWORD"] = secret
        flags = {}
        if mode != "plain":
            phases = stack.enter_context(recorder(4))
            reqs = stack.enter_context(sealed_recording(RATE*SECONDS*ROW.size))
            flags.update(expiry_watch=True, step_watch=True, request_fd=reqs, watch_fd=phases)
        with serve(4, "--initialize", *options, mtls=("tower-test", root), **flags) as (proc, control):
            info = control.info()
            check(not info["keys"] and not info["checkpoints"], "dirty server")
            try:
                with ExitStack() as clocks:
                    if mode == "clock":
                        clocks.enter_context(observe(folder))
                    event(case, "listening")
                    if place == "linux":
                        issue(folder, root, Path.cwd()/("latency" if mode == "plain" else "latency_steps"),
                              6502, secret, place, mode)
                    check(message() == case, "unexpected client")
                end = control.info()
                kill(proc)
            except Exception:
                try:
                    capture_stopped(folder, proc, 4)
                except (OSError, subprocess.SubprocessError) as error:
                    print("Could not preserve interrupted image", error, file=sys.stderr, flush=True)
                raise
            finally:
                if mode != "plain":
                    for name, fd in (("expiry.bin", reqs), ("phases.bin", phases)):
                        (folder/name).write_bytes(os.pread(fd, os.fstat(fd).st_size, 0))
        keys = ("keys", "durability", "shards", "ring", "cache_mib", "checkpoints", "logical_bytes",
                "storage_refusals", "rejected_commands", "reactor_forwarded", "pages_written", "pages_read",
                "commit_generations", "group_sets", "pace_groups", "async_expiry", "pack_reclaim",
                "scale_reclaim", "ring_start_pct", "native_mtls", "async_reclaim", "async_writes")
        if case.startswith("cycle-pipeline-"):
            keys += ("poll_us", "adaptive_wake", "rotate_accept", "read_depth", "share_gets",
                     "poll_gets_before_service", "wide_reclaim")
            keys += tuple(f"reactor_{i}_ring_async_commits" for i in range(4))
        row = dict(case=case, status=0, info={k: end[k] for k in keys},
                   written=media(), expiry_watch=int(mode != "plain"),
                   binary=digest(Path("towerd" if mode == "plain" else "towerd_steps")))
        (folder/"result").write_text(json.dumps(row))
        return recover(folder, {}, KEYS, False, False)


def guest(pilot, *, schedule=cases):
    import socket
    from desktop_trial import EXCHANGE, event, receive as message
    from resume_capacity import certificates
    check(platform.system() == "Linux" and socket.gethostname() == "tower-test" and
          Path("/.dockerenv").exists() and EXCHANGE.is_dir(), "expected isolated test guest")
    os.sched_setaffinity(0, {9})
    with tempfile.TemporaryDirectory() as d:
        folder = Path(d)
        certificates(folder)
        for cert in ("server-ca.crt", "client.crt", "client.key"):
            shutil.copyfile(folder/cert, EXCHANGE/cert)
            (EXCHANGE/cert).chmod(0o600)
        for case, place, mode in schedule(pilot):
            row = trial(folder, case, place, mode)
            (EXCHANGE/case/"verified").write_text(json.dumps(row))
            event(case, "verified")
            check(message() == "next", "missing acknowledgement")


def run(build, out, pilot, *, schedule=cases, client_run=issue, script="step_trial.py"):
    check(platform.system() == "Darwin", "run the host client on macOS")
    out.mkdir(mode=0o700)
    with bridge(build, out, script, "--pilot-guest" if pilot else "--guest") as (proc, exchange, cid):
        for case, place, mode in schedule(pilot):
            receive(proc, case, "ready")
            port = published(cid.read_text().strip())
            secret = secrets.token_hex(32)
            proc.stdin.write(secret+"\n")
            proc.stdin.flush()
            receive(proc, case, "listening")
            binary = (build if place == "linux" else ROOT/"build")/("latency" if mode == "plain" else "latency_steps")
            folder = exchange/case
            try:
                if place == "macos":
                    client_run(folder, exchange, binary, port, secret, place, mode)
                proc.stdin.write(case+"\n")
                proc.stdin.flush()
                receive(proc, case, "verified")
            except Exception:
                # Close stdin to signal the guest to preserve the failed
                # trial. Only the trial folder leaves the temporary mount.
                proc.stdin.close()
                proc.wait(120)
                if folder.exists():
                    folder.rename(out/case)
                raise
            row = json.loads((folder/"verified").read_text())
            row["client_binary"] = digest(binary)
            row["client_system"] = platform.system() if place == "macos" else "Linux"
            (folder/"verified").write_text(json.dumps(row))
            folder.rename(out/case)
            print(case, "p99_ns", row["GET"]["p99_ns"], "recovered", row["checked"], flush=True)
            proc.stdin.write("next\n")
            proc.stdin.flush()


if __name__ == "__main__":
    if sys.argv[1:] == ["--witness"]:
        witness()
    elif sys.argv[1:] in (["--guest"], ["--pilot-guest"]):
        guest(sys.argv[1] == "--pilot-guest")
    else:
        cli = argparse.ArgumentParser(description=__doc__)
        cli.add_argument("build", type=Path)
        cli.add_argument("output", type=Path)
        cli.add_argument("--pilot", action="store_true")
        args = cli.parse_args()
        run(args.build.resolve(), args.output.resolve(), args.pilot)
