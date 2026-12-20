# SPDX-License-Identifier: BUSL-1.1
"""Compare four and seven extents within each preselected guest phase."""
import argparse
from pathlib import Path

from endpoint_trial import run


def cases(pilot=False):
    if pilot:
        return [(f"cycle-queueclock-{i}-base","timed",[]) for i in (1,2)]
    # Within either guest phase the order is ABBA in the timed block
    # and BAAB in the plain block. The other phase reverses each choice.
    widths = [4,7,7,4,7,4,4,7]
    result = []
    for mode in ("timed","plain"):
        for width in widths:
            label = f"cycle-queueclock-{len(result)+1}-{mode}{width}"
            result.append((label,mode,["--wide-reclaim"] if width == 7 else []))
        widths = [11-x for x in widths]
    return result


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out", type=Path)
    cli.add_argument("--pilot", action="store_true")
    args = cli.parse_args()
    run(args.out, cases(args.pilot), True, witness=not args.pilot)
