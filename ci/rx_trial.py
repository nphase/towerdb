# SPDX-License-Identifier: BUSL-1.1
"""Match first receive timestamps to the TLS socket clocks on isolated Linux loopback."""
from pathlib import Path
import sys

from endpoint_trial import run


def cases():
    return [(f"cycle-queueclock-rx-{i}-{mode}", mode, ["--poll-us", "250"])
            for i, kind in enumerate("RPPRPRRP", 1)
            for mode in ["rx" if kind == "R" else "plain"]]


if __name__ == "__main__":
    run(Path(sys.argv[1]), cases(), True, witness=True, meter=True)
