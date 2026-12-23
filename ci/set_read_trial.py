# SPDX-License-Identifier: BUSL-1.1
"""Pair four SPDK subsystem recordings with the split-socket client on loopback."""
import argparse
from contextlib import contextmanager, ExitStack
import gzip
import os
from pathlib import Path
import struct
import sys
import tempfile

from durable_report import check
from live_stages import REQUEST, socket_recording
from owner_watch import recorder, sealed_recording
from rate_sweep import Case

# B and C are the same 75% and 92% cases as the 8,000/s rate controls.
# T instruments both endpoints. U keeps the production binaries. D delays
# every 256th read on the target, including non-GETs, as a positive control.
MODES = dict(T="timed", U="plain", D="delay")
SYNC_SIZE = 16 + 48 * (1 << 18)
POLLERS = {"shared": 1, "split": 4}


def schedule(pilot=False, fsync=False, placement=False):
    if placement:
        check(not pilot and not fsync, "placement runs have no tracing")
        pairs = ["BS", "BF", "CF", "CS"]
        return [Case(f"{i:02d}-{code}", 8000, 3, True, code[0] == "C",
                     "shared" if code[1] == "S" else "split")
                for i, code in enumerate(pairs + pairs[::-1], 1)]
    order = ["CD", "BT"] if pilot else ["CT", "BT", "BU", "CU", "CU", "BU", "BT", "CT", "CD"]
    modes = dict(MODES, T="sync", D="sync-delay") if fsync else MODES
    return [Case(f"{i:02d}-{code}", 8000, 3, True, code[0] == "C", modes[code[1]])
            for i, code in enumerate(order, 1)]


def dump(folder, name, fd, count, offset=0):
    raw = os.pread(fd, count, offset)
    check(len(raw) == count, "short read recording")
    with gzip.open(folder/(name+".bin.gz"), "xb", compresslevel=1) as f:
        f.write(raw)
    return raw


@contextmanager
def capture(folder, arm):
    count = arm.rate * arm.seconds
    if arm.recording in POLLERS:
        yield {}, dict(pollers=POLLERS[arm.recording]), None
        return
    with socket_recording(folder, count, arm.recording != "plain") as (req, clock):
        if arm.recording == "slices":
            from owner_lanes_trial import save_slices
            with recorder(4, timing=True) as watch:
                yield dict(request_fd=req, watch_fd=watch), {}, clock
                save_slices(folder, watch, clock)
            return
        if arm.recording in ("sockets", "plain"):
            yield dict(request_fd=req), {}, clock
            return
        from endpoint_trial import POLL_SIZE, SAMPLE, TARGET_SIZE
        check(arm.recording in ("delay", "timed", "sync", "sync-delay") and sys.byteorder == "little",
              "unsupported read capture")
        with ExitStack() as stack:
            def file(n):
                return stack.enter_context(sealed_recording(n))
            phases = stack.enter_context(recorder(4))
            requests, polls, target = file(count*SAMPLE.size), file(4*POLL_SIZE), file(TARGET_SIZE)
            sync = file(SYNC_SIZE) if arm.recording.startswith("sync") else None
            yield (dict(watch_fd=phases, request_fd=requests, poll_fd=polls),
                   dict(read_fd=target, delay=arm.recording.endswith("delay"), sync_fd=sync), clock)
            # Serialize only after process loss and successful cold scan.
            raw = dump(folder, "endpoints", requests, count*SAMPLE.size)
            basic = b"".join(REQUEST.pack(*r[:19]) for r in SAMPLE.iter_unpack(raw))
            check(os.pwrite(req, basic, 0) == len(basic), "short request projection")
            for i in range(4):
                n, = struct.unpack("<Q", os.pread(polls, 8, i*POLL_SIZE))
                check(0 < 8*n <= POLL_SIZE-8, "invalid poll history")
                dump(folder, f"polls{i}", polls, 8*n, i*POLL_SIZE+8)
            n, = struct.unpack("<Q", os.pread(target, 8, 8))
            check(32 < 32+48*n <= TARGET_SIZE, "invalid read count")
            dump(folder, "target", target, 32+48*n)
            if sync is not None:
                n, = struct.unpack("<Q", os.pread(sync, 8, 8))
                check(16 < 16+48*n <= SYNC_SIZE, "invalid flush count")
                dump(folder, "sync", sync, 16+48*n)


if __name__ == "__main__":
    from live_churn_trial import run

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--pilot", action="store_true")
    cli.add_argument("--fsync", action="store_true", help="measure synchronous FLUSH calls on the target")
    cli.add_argument("--placement", action="store_true", help="compare one and four pollers without timing")
    args = cli.parse_args()
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), args.output, 16000, 3, 8000, 95, None, sockets=500, owner_window=16,
            sweep=schedule(args.pilot, args.fsync, args.placement), audit_recovery=True)
