# SPDX-License-Identifier: BUSL-1.1
"""Alternate DRAM index widths on four copies of one sealed controller set."""
import argparse
from pathlib import Path
import tempfile

from live_churn_trial import run

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--dense", action="store_true")
    modes.add_argument("--word", action="store_true")
    args = parser.parse_args()
    output = args.output
    output.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), output, 16000, 60, 3000, 95, None,
            compact_order="DWWD" if args.word else "CDDC" if args.dense else "SCCS",
            coalesce_mset=True, nvme_stats=args.dense or args.word)
