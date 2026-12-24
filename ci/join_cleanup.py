# SPDX-License-Identifier: BUSL-1.1
"""Compare separate and shared SET/cleaner publications on four identical images."""
import argparse
from pathlib import Path
import tempfile

from live_churn_trial import run

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--settle", action="store_true", help="wait for automatic cleanup before stopping")
    args = parser.parse_args()
    output = args.output
    output.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), output, 16000, 60, 3000, 95, None,
            cleanup_order="JSSJ" if args.reverse else "SJJS", coalesce_mset=True,
            nvme_stats=True, settle=args.settle)
