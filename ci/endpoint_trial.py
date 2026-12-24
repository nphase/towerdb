# SPDX-License-Identifier: BUSL-1.1
"""Compare target service, polling and reactor consumption in a private Linux container."""
import argparse
from contextlib import ExitStack, nullcontext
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
from step_trial import RATE, SECONDS, KEYS, issue, digest, observe
from owner_watch import recorder, sealed_recording, recording_size

POLL_SIZE = 8*(1+(4 << 20))
TARGET_SIZE = 32+48*(1 << 21)
SAMPLE = struct.Struct("<33Q")
TURN = struct.Struct("<43Q")
INBOUND = struct.Struct("<23Q")
RX_INBOUND = struct.Struct("<30Q")
OUTBOUND = struct.Struct("<19Q")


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


def trial(root, out, case, mode, center=None, changes=None, witness=False, meter=False, client_run=issue):
    from allocator_trial import OPTIONS
    from network_trial import ticks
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
    turns = changes is not None
    arrivals = mode in ("arrivals", "rx")
    inbound_layout = RX_INBOUND if mode == "rx" else INBOUND
    if turns:
        if "--poll-us" in changes:
            i = options.index("--poll-us")
            del options[i:i+2]
        options.extend(changes)
    server = ("towerd_turns" if turns else "towerd_endpoints") if timed else "towerd"
    client = "latency_steps" if timed else "latency"
    if arrivals:
        check(turns and center is not None and witness, "missing owner or spare clock")
        server = "towerd_rx" if mode == "rx" else "towerd_arrivals"
        client = "latency_arrivals"
    with ExitStack() as stack:
        def file(size):
            return stack.enter_context(sealed_recording(size))
        flags = {}
        target = outbound = None
        if timed:
            phases = stack.enter_context(recorder(4))
            reqs = file(RATE*SECONDS*(TURN if turns else SAMPLE).size)
            flags.update(expiry_watch=True, step_watch=True, watch_fd=phases, request_fd=reqs)
            if turns:
                flags.update(turn_watch=True)
                if arrivals:
                    inbound = file(RATE*SECONDS*inbound_layout.size)
                    outbound = file(RATE*SECONDS*OUTBOUND.size)
                    flags.update(arrival_fd=inbound, rx_clock=mode == "rx")
            else:
                polls, target = file(4*POLL_SIZE), file(TARGET_SIZE)
                flags.update(poll_fd=polls)
        with ram(temp, read_fd=target, delay=mode=="delay") as media:
            with serve(4, "--initialize", *options, mtls=("127.0.0.1", root), **flags) as (proc, control):
                check(not control.info()["keys"], "dirty server")
                try:
                    if center is not None:
                        # Leave room for warmup before the selected interval.
                        wait = (center-time.monotonic_ns())/1e9 - 6.5
                        # First center is 12 to <72 s from scheduling. After
                        # the 6.5 s warmup deduction a wait can exceed 60 s.
                        check(0 < wait < 66, "missed timing window")
                        time.sleep(wait)
                    if meter:
                        start_ns,cpu = time.monotonic_ns(),ticks(proc)
                    with observe(folder) if witness else nullcontext():
                        client_run(folder, root, Path.cwd()/client, 6502, env["TOWER_PASSWORD"], "linux",
                                   "arrivals" if arrivals else mode,
                                   host="127.0.0.1", announce=center is not None, arrival_fd=outbound)
                    if meter:
                        measured = dict(ticks=ticks(proc)-cpu, hz=os.sysconf("SC_CLK_TCK"),
                                        wall_ns=time.monotonic_ns()-start_ns)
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
            if turns:
                keys += ("poll_us", "adaptive_wake", "rotate_accept")
                keys += ("pace_reclaim", "wide_reclaim", "coalesce_reclaim_reads", "reclaim_pause_us",
                         "yield_reclaim", "reuse_reclaim_reads", "early_probes", "publish_during_gets")
                keys += tuple(f"reactor_{i}_{k}" for i in range(4) for k in (
                    "joined_sets", "ring_async_commits", "ring_async_reads", "ring_async_writes",
                    "ring_async_extents", "ring_extra_slices", "expiry_commits", "probe_reads"))
                if end["wide_reclaim"]:
                    keys += tuple(f"reactor_{i}_ring_wide_commits" for i in range(4))
                if "poll_gets_before_service" in end:
                    keys += ("poll_gets_before_service",)
                    keys += tuple(f"reactor_{i}_async_gets" for i in range(4))
                    if end["poll_gets_before_service"]:
                        keys += tuple(f"reactor_{i}_{k}" for i in range(4) for k in (
                            "extra_get_polls", "useful_get_polls", "extra_get_completions"))
            row = dict(case=case, status=0, info={k:end[k] for k in keys}, written=media(),
                       expiry_watch=int(timed), binary=digest(Path(server)), client_binary=digest(Path(client)),
                       client_system="Linux", target_binary=digest(Path("tower_reads") if target is not None else
                                                                  Path("/opt/spdk/build/bin/nvmf_tgt")))
            if meter:
                row["server_cpu"] = measured
            if center is not None:
                row["center"] = center
            (folder/"result").write_text(json.dumps(row))
            # The target stays up across process loss. Verify before decoding.
            row = recover(folder, {}, KEYS, False, False)
            (folder/"verified").write_text(json.dumps(row))
        if timed:
            save(folder, phases, "phases.bin", recording_size(4, False))
        if timed and turns:
            save(folder, reqs, "turns", RATE*SECONDS*TURN.size)
        if arrivals:
            save(folder, inbound, "inbound", RATE*SECONDS*inbound_layout.size)
            save(folder, outbound, "outbound", RATE*SECONDS*OUTBOUND.size)
        if target is not None:
            save(folder, reqs, "reads", RATE*SECONDS*SAMPLE.size)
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


def run(out, trials, paired, witness=False, meter=False, client_run=issue):
    check(Path("/.dockerenv").is_file() and len(Path("/proc/net/route").read_text().splitlines()) == 1 and
          all(name == "lo" or Path("/sys/class/net",name,"operstate").read_text().strip() == "down"
              for _,name in socket.if_nameindex()) and
          set(range(1,13 if witness else 12)) <= os.sched_getaffinity(0), "expected network-isolated Linux test container")
    from resume_capacity import certificates
    out.mkdir(mode=0o700)
    os.sched_setaffinity(0,{9})
    with tempfile.TemporaryDirectory() as name:
        base = Path(name)
        certificates(base)
        earliest = time.monotonic_ns()+12*10**9
        first = earliest+(BASE-earliest)%MINUTE
        for i,(label,mode,changes) in enumerate(trials):
            trial(base, out, label, mode, first+i*MINUTE//2 if paired else None, changes, witness, meter, client_run)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    group = cli.add_mutually_exclusive_group()
    group.add_argument("--pilot", action="store_true")
    group.add_argument("--paired", action="store_true")
    args = cli.parse_args()
    run(args.out, [(label,mode,None) for label,mode in cases(args.pilot,args.paired)], args.paired)
