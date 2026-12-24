# SPDX-License-Identifier: BUSL-1.1
"""Replay a fixed amount of live traffic in both orders on identical controller images."""
import argparse
from pathlib import Path
import tempfile
from typing import NamedTuple

RATES = (400, 800, 1200, 1600, 2400, 4000)
COMMANDS = 24000


class Case(NamedTuple):
    name: str
    rate: int
    seconds: int
    combine: bool
    no_clean: bool
    recording: str = "sockets"
    feedback: bool | None = None
    owner_lanes: bool = False
    trigger: str | None = None
    resume: str | None = None
    followers: str | None = None
    follower_depth: int = 8


def cases(rates=RATES, commands=COMMANDS, cleaning_control=False):
    if not rates or list(rates) != sorted(set(rates)) or not 0 < commands <= 262144 or any(
            r < 20 or r % 20 or commands % r for r in rates):
        raise ValueError("use increasing multiples of 20 dividing 1..262144 commands")
    pair = "BC" if cleaning_control else "AB"
    up = [(r, mode) for i, r in enumerate(rates) for mode in (pair[::-1] if i % 2 else pair)]
    return [Case(f"{i:02d}-{mode}-{r}", r, commands // r, mode != "A", mode == "C")
            for i, (r, mode) in enumerate(up + up[::-1], 1)]


def arguments(cli):
    cli.add_argument("--rates", type=int, nargs="+", default=RATES)
    cli.add_argument("--commands", type=int, default=COMMANDS)
    cli.add_argument("--cleaning-control", action="store_true",
                     help="coalesce throughout and compare 75%% against a proven no-cleaning trigger")


if __name__ == "__main__":
    from live_churn_trial import run

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--audit-recovery", action="store_true",
                     help="run towerctl before and after each cold scan and account for expiry deletions")
    arguments(cli)
    args = cli.parse_args()
    trials = cases(args.rates, args.commands, args.cleaning_control)
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), args.output, 16000, trials[0].seconds, trials[0].rate, 95, None,
            sockets=500, owner_window=16, sweep=trials, audit_recovery=args.audit_recovery)
