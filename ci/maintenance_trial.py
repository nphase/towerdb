# SPDX-License-Identifier: BUSL-1.1
"""One local, encrypted minute against a fresh file-backed SPDK namespace."""
import argparse
import json
import os
from pathlib import Path
import tempfile
import uuid

from cycle_report import ROTATIONS, wire_order
from cycle_trial import run
from durable_report import check
from resume_capacity import HOST, target
from route_trial import measure
from tls import certificates


def trial(folder, trace, pace, rotation=None):
    os.sched_setaffinity(0, {9})
    case, = wire_order("pcie-minute")
    path = folder / case
    path.mkdir(parents=True)
    # Use the same command stream and narrow geometry as the SSD minute,
    # but a fresh AIO file and NVMe/TCP. There is no physical PCIe path here.
    settings = dict(slot=1, serial="TOWER0001", pci=None, trace=trace, pace=pace)
    if rotation is not None:
        check(rotation in range(1, 9) and not (trace or pace), "rotation trial settings")
        settings.update(region=f"rotate-{rotation}", slot=53+rotation,
                        rotation=ROTATIONS[rotation-1])
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        certificates(root)
        images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
        for i, image in enumerate(images):
            with image.open("xb") as f:
                size = (128 if rotation else 1) << 30
                f.truncate(size if i == 0 else 64 * 4096)

        def driver(out, p):
            options = ["--trace-requests"] if trace else []
            cmd = ["taskset", "-c", "10,11", "./latency_scratch", *options, "--churn-ms", "100",
                   "--windows-gaps" if trace else "--windows", "--poll-workers", "2",
                   "--tls", HOST, root/"server-ca.crt", root/"client.crt", root/"client.key",
                   "6502", "20", "16000", "60", "58000"]
            return measure(out, cmd, p, capacity=True, timeout=600)

        with target(root, images, 0):
            row = run(path, driver, mtls=(HOST, root), scratch=settings)
    check(row["info"]["pace_reclaim"] == int(pace) and row["info"]["scratch_pcie"] == 0,
          "incorrect local fixture")
    row["fixture"] = "file-nvme-tcp"
    if rotation is not None:
        check(row["rotation_trial"] == rotation, "wrong rotation trial")
        from cycle_report import validate
        validate(row, local_maintenance=True)
    (path/"verified").write_text(json.dumps(row, separators=(",", ":"))+"\n")
    print(folder, "checked", row["checked"], "refused", row["CAPACITY"]["refused"],
          "GET p99 ns", row["GET"]["p99_ns"], flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("folder", type=Path)
    cli.add_argument("--trace", action="store_true")
    cli.add_argument("--pace", action="store_true")
    cli.add_argument("--rotation", type=int, choices=range(1, 9))
    args = cli.parse_args()
    trial(args.folder, args.trace, args.pace, args.rotation)
