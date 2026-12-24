# SPDX-License-Identifier: BUSL-1.1
"""Isolated 85/15 run with one target CPU, identical starting images and real file syncs."""
from contextlib import contextmanager
import argparse
import json
import os
from pathlib import Path
import sys
import tempfile

from cleaning_seed import checksum
from durable_report import check
from flush_trace import HEAD, EVENT, SIZE, ORDER
from owner_watch import sealed_recording
from set_read_trial import dump


@contextmanager
def recording(folder, arm, commands):
    mode = "aio" if arm.upper() in ("A", "P") else "inline"
    if arm.islower():
        yield (mode, None, None), None
        return
    check(0 < commands <= 262144, "invalid trace length")
    size = 8 + 32 * commands
    with sealed_recording(SIZE) as trace, sealed_recording(size) as clock:
        try:
            yield (mode, trace, None), clock
        finally:
            # Preserve the raw observations even on a failed trial.
            version, enabled, n, errors = HEAD.unpack(os.pread(trace, HEAD.size, 0))
            if 0 < n <= 1 << 21:
                dump(folder, "bdev", trace, HEAD.size + n*EVENT.size)
                dump(folder, "client", clock, size)
        check((version, enabled, errors) == (1, int(mode == "aio"), 0) and 0 < n <= 1 << 21,
              "missing or failed target recording")


if __name__ == "__main__":
    from live_churn_trial import run
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    check(sys.byteorder == "little" and Path("/.dockerenv").exists(), "use the isolated Linux image")
    args.output.mkdir()
    order = "IA" if args.pilot else ORDER
    binaries = {p: checksum(Path(p)) for p in ("tower_flush", "towerd", "towerctl", "latency")}
    (args.output/"setup.json").write_text(json.dumps(dict(binaries=binaries, order=order))+"\n")
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), args.output, 16000, 3 if args.pilot else 60, 3000, 95, None,
            flush_order=order, coalesce_mset=True)
