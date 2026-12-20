# SPDX-License-Identifier: BUSL-1.1
"""Measure command admission at two socket polling settings on a private RAM fixture."""
import argparse
from pathlib import Path

from endpoint_trial import run


def cases(pilot=False):
    if pilot:
        return [(f"cycle-queueclock-admit-{i}-base","arrivals",[]) for i in (1,2)]
    # Center and offset alternate. Each setting goes first and second
    # within each phase, and the ordinary binaries reverse the order.
    result = []
    order = [250,10000,10000,250,10000,250,250,10000]
    for mode in ("arrivals","plain"):
        for us in order:
            label = f"cycle-queueclock-admit-{len(result)+1}-{mode}-{us}"
            result.append((label,mode,["--poll-us",str(us)]))
        order = [10000 if us == 250 else 250 for us in order]
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    run(args.out, cases(args.pilot), True, witness=True, meter=not args.pilot)
