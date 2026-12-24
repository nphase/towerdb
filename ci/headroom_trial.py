# SPDX-License-Identifier: BUSL-1.1
"""Charge each cleaner for the explicit pass returning all four owners to equal occupancy."""
from pathlib import Path
import sys
import tempfile

from live_churn_trial import run

if __name__ == "__main__":
    output = Path(sys.argv[1])
    output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), output, 16000, 60, 3000, 95, None, headroom_order="SHFFHS",
            coalesce_mset=True, nvme_stats=True, settle=True, post_cleanup="full")
