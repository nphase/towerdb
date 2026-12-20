# SPDX-License-Identifier: BUSL-1.1
"""Compare target service, polling and reactor consumption in a private Linux container."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import struct
import tempfile
import time

from durable_report import check
from guest_period import BASE, MINUTE
from step_trial import RATE, SECONDS, KEYS, issue, digest
from owner_watch import recorder, sealed_recording, recording_size

POLL_SIZE = 8*(1+(4 << 20))
TARGET_SIZE = 32+48*(1 << 21)
SAMPLE = struct.Struct("<33Q")


def cases(pilot, paired=False):
    if paired:
        return [(f"cycle-ends-pair-{i}-{mode}",mode) for i,mode in
                enumerate(["timed", "plain", "timed", "timed", "plain", "timed", "timed", "timed"],1)]
    modes = ["delay"] if pilot else ["plain", "timed", "timed", "plain"]*2
    return [(f"cycle-ends-{i}-{mode}",mode) for i,mode in enumerate(modes,1)]


def save(folder, fd, name, size, offset=0):
    data = os.pread(fd,size,offset)
    check(len(data) == size, "short recording")
    (folder/name).write_bytes(data)


def trial(root, out, case, mode, center=None):
    from allocator_trial import OPTIONS
    from cycle_trial import recover
    from desktop_trial import ram
    from resume_capacity import serve, kill, env
    from group_probe_trial import capture_stopped
    folder = out/case
    folder.mkdir()
    temp = root/case
    temp.mkdir()
    options = list(OPTIONS)
    options[options.index("--ring-start-pct")+1] = "93"
    options.extend(["--scale-reclaim", "--pack-reclaim"])
    timed = mode != "plain"
    server = "towerd_endpoints" if timed else "towerd"
    client = "latency_steps" if timed else "latency"
    with ExitStack() as stack:
        def file(size):
            return stack.enter_context(sealed_recording(size))
        flags = {}
        target = None
        if timed:
            phases = stack.enter_context(recorder(4))
            reqs, polls, target = file(RATE*SECONDS*SAMPLE.size), file(4*POLL_SIZE), file(TARGET_SIZE)
            flags.update(expiry_watch=True, step_watch=True, watch_fd=phases, request_fd=reqs, poll_fd=polls)
        with ram(temp, read_fd=target, delay=mode=="delay") as media:
            with serve(4, "--initialize", *options, mtls=("127.0.0.1", root), **flags) as (proc, control):
                check(not control.info()["keys"], "dirty server")
                try:
                    if center is not None:
                        # Leave room for warmup before the selected interval.
                        wait = (center-time.monotonic_ns())/1e9 - 6.5
                        check(0 < wait < 60, "missed timing window")
                        time.sleep(wait)
                    issue(folder, root, Path.cwd()/client, 6502, env["TOWER_PASSWORD"], "linux", mode,
                          host="127.0.0.1", announce=center is not None)
                    end = control.info()
                    kill(proc)
                except Exception:
                    try:
                        capture_stopped(folder, proc, 4)
                    except (OSError, subprocess.SubprocessError) as error:
                        print("Could not preserve interrupted image", error, file=sys.stderr, flush=True)
                    raise
            keys = ("keys", "durability", "shards", "ring", "cache_mib", "checkpoints", "logical_bytes",
                    "storage_refusals", "rejected_commands", "reactor_forwarded", "pages_written", "pages_read",
                    "commit_generations", "group_sets", "pace_groups", "async_expiry", "pack_reclaim",
                    "scale_reclaim", "ring_start_pct", "native_mtls", "async_reclaim", "async_writes",
                    "share_gets", "read_depth")
            row = dict(case=case, status=0, info={k:end[k] for k in keys}, written=media(),
                       expiry_watch=int(timed), binary=digest(Path(server)), client_binary=digest(Path(client)),
                       client_system="Linux", target_binary=digest(Path("tower_reads") if timed else
                                                                  Path("/opt/spdk/build/bin/nvmf_tgt")))
            if center is not None:
                row["center"] = center
            (folder/"result").write_text(json.dumps(row))
            # The target stays up across process loss. Verify before decoding.
            row = recover(folder, {}, KEYS, False, False)
            (folder/"verified").write_text(json.dumps(row))
        if timed:
            save(folder, reqs, "reads", RATE*SECONDS*SAMPLE.size)
            save(folder, phases, "phases.bin", recording_size(4, False))
            for i in range(4):
                n, = struct.unpack("<Q", os.pread(polls, 8, i*POLL_SIZE))
                check(0 < n*8 < POLL_SIZE, "missing or excessive poll data")
                save(folder, polls, f"polls{i}", 8*n, i*POLL_SIZE+8)
            version,n,complete,every = struct.unpack("<4Q", os.pread(target, 32, 0))
            check(version == 1 and n and n <= 1 << 21 and every == (256 if mode=="delay" else 0),
                  "invalid target")
            save(folder, target, "target", 32+48*n)
            print("recorded", n, "target reads,", complete, "completed", flush=True)
        print(case, "GET p99 ns", row["GET"]["p99_ns"], "recovered", row["checked"], flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    group = cli.add_mutually_exclusive_group()
    group.add_argument("--pilot", action="store_true")
    group.add_argument("--paired", action="store_true")
    args = cli.parse_args()
    check(Path("/.dockerenv").is_file() and len(Path("/proc/net/route").read_text().splitlines()) == 1 and
          all(name == "lo" or Path("/sys/class/net",name,"operstate").read_text().strip() == "down"
              for _,name in socket.if_nameindex()) and
          set(range(1,12)) <= os.sched_getaffinity(0), "expected network-isolated Linux test container")
    from resume_capacity import certificates
    args.out.mkdir(mode=0o700)
    os.sched_setaffinity(0,{9})
    with tempfile.TemporaryDirectory() as name:
        base = Path(name)
        certificates(base)
        earliest = time.monotonic_ns()+12*10**9
        first = earliest+(BASE-earliest)%MINUTE
        for i,(label,mode) in enumerate(cases(args.pilot, args.paired)):
            trial(base, args.out, label, mode, first+i*MINUTE//2 if args.paired else None)
