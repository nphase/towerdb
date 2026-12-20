# SPDX-License-Identifier: BUSL-1.1
"""One local, encrypted minute against a fresh file-backed SPDK namespace."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import tempfile
import uuid

from cycle_report import ROTATIONS, space_arm, validate, wire_order
from cycle_trial import run
from durable_report import check
from owner_watch import sealed_recording
from resume_capacity import HOST, target
from route_trial import measure
from tls import certificates


def trial(folder, trace, pace, rotation=None, cache=None, sockets=None, worker_gaps=False,
          ring_cache=False, publications=False, gaps=False):
    check(not gaps or (publications and sockets is None and rotation in (1, 2, 5, 6)),
          "paired client gaps require a traced rotation arm with --publications")
    check(not worker_gaps or sockets == "tls", "worker gaps require TLS timing without extra polls")
    check(not ring_cache or (cache in range(9, 13) and not trace and not publications), "ring cache trial settings")
    if publications:
        check(cache is None or cache in (2, 5), "invalid publication recording")
        trace = True
    if sockets is not None:
        check(sockets in ("tls", "poll") and cache in (2, 5), "socket trial settings")
        trace = True
    os.sched_setaffinity(0, {9})
    case, = wire_order("pcie-minute")
    path = folder / case
    path.mkdir(parents=True)
    # Use the same command stream and narrow geometry as the SSD minute,
    # but a fresh AIO file and NVMe/TCP. There is no physical PCIe path here.
    settings = dict(slot=1, serial="TOWER0001", pci=None, trace=trace, pace=pace, publications=publications)
    if cache is not None:
        check(cache in range(1, 13) and rotation is None and not pace and
              (not trace or cache in (2, 5) or cache >= 9), "cache trial settings")
        cases = wire_order("pcie-cache") + wire_order("pcie-partial")
        settings.update(space_arm(cases[cache-1]))
        # Local timings have their own case name and cannot enter a two-host report.
        settings["trace"] = trace
        if ring_cache:
            settings["ring_cache"] = True
    if rotation is not None:
        check(rotation in range(1, 9) and not pace and (not trace or publications), "rotation trial settings")
        settings.update(region=f"rotate-{rotation}", slot=53+rotation,
                        rotation=ROTATIONS[rotation-1])
    with tempfile.TemporaryDirectory() as name, ExitStack() as stack:
        root = Path(name)
        client_fd = worker_fd = gap_fd = None
        if gaps:
            import request_gaps
            gap_fd = stack.enter_context(request_gaps.record())
        if worker_gaps:
            worker_fd = stack.enter_context(sealed_recording(8*(2*(4+5*65536)+960000)))
        if sockets:
            settings["socket_fd"] = stack.enter_context(sealed_recording(960000 * 18 * 8))
            client_fd = stack.enter_context(sealed_recording(960000 * 19 * 8))
        certificates(root)
        images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
        for i, image in enumerate(images):
            with image.open("xb") as f:
                size = (160 if cache else 128 if rotation else 1) << 30
                f.truncate(size if i == 0 else 64 * 4096)

        def driver(out, p):
            options = ["--trace-requests"] if trace else []
            if cache is not None:
                options.insert(0, "--response-control")
            cmd = ["taskset", "-c", "10,11", "./latency_scratch", *options, "--churn-ms", "100",
                   "--windows-gaps" if trace else "--windows", "--poll-workers", "2",
                   "--tls", HOST, root/"server-ca.crt", root/"client.crt", root/"client.key",
                   "6502", "20", "16000", "60", "58000"]
            return measure(out, cmd, p, capacity=True, timeout=600,
                           socket_fd=client_fd, poll_readiness=sockets == "poll", worker_fd=worker_fd,
                           gap_fd=gap_fd)

        with target(root, images, 0):
            row = run(path, driver, mtls=(HOST, root), scratch=settings)
        if gaps:
            # Preserve the measured interval and stop the server at the ordinary
            # boundary before copying the client log, as on separate hosts.
            request_gaps.save(path/"gaps.bin", gap_fd, (path/"client").read_bytes())
        if sockets:
            row["socket_trace"] = sockets
            recordings = {"client": client_fd, "server": settings["socket_fd"]}
            if worker_gaps:
                row["worker_gaps"] = 1
                recordings["worker"] = worker_fd
            for side, fd in recordings.items():
                count = os.fstat(fd).st_size
                raw = os.pread(fd, count, 0)
                check(len(raw) == count, "short socket recording")
                (path/f"{side}-io.bin").write_bytes(raw)
    check(row["info"]["pace_reclaim"] == int(pace) and row["info"]["scratch_pcie"] == 0,
          "incorrect local fixture")
    row["fixture"] = "file-nvme-tcp"
    if rotation is not None:
        check(row["rotation_trial"] == rotation, "wrong rotation trial")
    if cache is not None:
        check(row["cache_trial"] == cache, "wrong cache trial")
    if cache is not None or rotation is not None:
        validate(row, local_maintenance=True, ring_cache=ring_cache)
    (path/"verified").write_text(json.dumps(row, separators=(",", ":"))+"\n")
    print(folder, "checked", row["checked"], "refused", row["CAPACITY"]["refused"],
          "GET p99 ns", row["GET"]["p99_ns"], flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("--trace", action="store_true")
    cli.add_argument("--sockets", choices=("tls", "poll"), help="measure endpoint calls on cache trials 2 and 5")
    cli.add_argument("--worker-gaps", action="store_true", help="time client worker steps with --sockets tls")
    cli.add_argument("--pace", action="store_true")
    cli.add_argument("--publications", action="store_true", help="capture every NVMe write and flush callback")
    cli.add_argument("--request-gaps", action="store_true", help="pair client gaps with rotation callbacks")
    cli.add_argument("--ring-cache", action="store_true", help="use log order on partial cache trials")
    layout = cli.add_mutually_exclusive_group()
    layout.add_argument("--cache", type=int, choices=range(1, 13))
    layout.add_argument("--rotation", type=int, choices=range(1, 9))
    args = cli.parse_args()
    trial(args.folder, args.trace, args.pace, args.rotation, args.cache, args.sockets, args.worker_gaps,
          args.ring_cache, args.publications, args.request_gaps)
