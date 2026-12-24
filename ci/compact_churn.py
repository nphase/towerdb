# SPDX-License-Identifier: BUSL-1.1
"""Alternate DRAM index widths on four copies of one sealed controller set."""
from pathlib import Path
import sys
import tempfile

from live_churn_trial import run

if __name__ == "__main__":
    output = Path(sys.argv[1])
    output.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), output, 16000, 60, 3000, 95, None, compact_order="SCCS", coalesce_mset=True)
