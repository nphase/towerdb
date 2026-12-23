# SPDX-License-Identifier: BUSL-1.1
"""Repeat the 200K workload with paired reads before and after each forced restart."""
import argparse
from pathlib import Path
import tempfile

from rate_sweep import Case


def cases():
    return [Case(f"{i:02d}-{mode}", 3000, 8, False, mode == "delayed", "plain")
            for i, mode in enumerate(("normal", "delayed", "delayed", "normal"), 1)]


if __name__ == "__main__":
    from live_churn_trial import run

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), args.output, 200000, 8, 3000, 95, None, sockets=500, owner_window=16,
            sweep=cases(), audit_recovery=True, paired_verifier=True)
