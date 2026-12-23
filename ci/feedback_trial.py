# SPDX-License-Identifier: BUSL-1.1
"""Compare ordinary and feedback-based page pacing from identical four-owner images."""
import argparse
from pathlib import Path
import tempfile
from rate_sweep import Case

# The smaller population is deliberately overwritten repeatedly.
FIXTURES = {"start": (200000, 3000, 8), "turnover": (4000, 1600, 60)}


def cases(fixture):
    _, rate, seconds = FIXTURES[fixture]
    return [Case(f"{i:02d}-{mode}", rate, seconds, False, False, "plain", mode == "feedback")
            for i, mode in enumerate(("fixed", "feedback", "feedback", "fixed"), 1)]


if __name__ == "__main__":
    from live_churn_trial import run

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("fixture", choices=FIXTURES)
    args = cli.parse_args()
    count, rate, seconds = FIXTURES[args.fixture]
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), args.output, count, seconds, rate, 95, None, settle=True, sockets=500,
            owner_window=16, sweep=cases(args.fixture), audit_recovery=True, paired_verifier=True)
