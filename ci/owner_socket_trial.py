# SPDX-License-Identifier: BUSL-1.1
"""Compare socket placement with identical four-controller images and serial lane schedules."""
import argparse
import os
from pathlib import Path
import tempfile

from cleaning_seed import prepare
from cleaning_trial import run
from socket_routing import MODES


def trial(output, seconds, rate):
    order = MODES
    if seconds == 60:
        order += order[::-1]
    output.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        seed = Path(tmp)/"seed"
        prepare(seed, False, socket_seconds=seconds)
        for i, mode in enumerate(order, 1):
            case = output/f"cycle-match-{mode}-{i}"
            case.mkdir()
            with tempfile.TemporaryDirectory() as scratch:
                run(seed, Path(scratch), case, 95, 0, plain=True, pollers=1,
                    socket_mode=mode, socket_rate=rate)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--seconds", type=int, choices=(8, 60), default=8)
    cli.add_argument("--rate", type=int, choices=(3000, 16000), default=16000)
    args = cli.parse_args()
    os.sched_setaffinity(0, {9})
    trial(args.output, args.seconds, args.rate)
