# SPDX-License-Identifier: BUSL-1.1
"""Charge each cleaner for the explicit pass returning all four owners to equal occupancy."""
import argparse
from pathlib import Path
import tempfile

from live_churn_trial import run

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--trim-prefix", action="store_true")
    args = parser.parse_args()
    output = args.output
    output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        order = "HTTH" if args.trim_prefix else "SHFFHS"
        run(Path(root), output, 16000, 60, 3000, 95, None, headroom_order=order,
            coalesce_mset=True, nvme_stats=True, settle=True, post_cleanup="full")
