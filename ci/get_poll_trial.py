# SPDX-License-Identifier: BUSL-1.1
"""Interleave one extra GET completion check with the ordinary storage loop."""
from pathlib import Path
import sys

from endpoint_trial import run

FLAG = "--poll-gets-before-service"


def cases():
    # Center and offset timings alternate. Reverse the first arm in
    # each timing stratum, then reverse the controls for the plain build.
    result = []
    for mode, order in (("rx","CEECECCE"), ("plain","ECCECEEC")):
        for arm in order:
            name = f"cycle-queueclock-check-{len(result)+1}-{mode}-{arm}"
            result.append((name,mode,["--poll-us","250"]+([FLAG] if arm == "E" else [])))
    return result


if __name__ == "__main__":
    run(Path(sys.argv[1]),cases(),True,witness=True,meter=True)
