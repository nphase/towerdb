# SPDX-License-Identifier: BUSL-1.1
"""Compare pre-start verification and the online scan on identical four-owner fixtures."""
from pathlib import Path
import sys
import tempfile

from live_churn_trial import run

if __name__ == "__main__":
    output = Path(sys.argv[1])
    output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), output, 16000, 60, 3000, 95, None, compact_order="SD",
            coalesce_mset=True, nvme_stats=True)
