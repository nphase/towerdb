# SPDX-License-Identifier: BUSL-1.1
"""Compare in-capsule NVMe/TCP limits in both orders with the same stream."""
import argparse
from pathlib import Path

from commit_trial import launch

# Keep neighboring pairs on the same binaries and reverse both comparisons.
ORDER = ((4096,False),(16384,False),(16384,True),(4096,True))
ORDER += ORDER[::-1]


if __name__=="__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("out",type=Path)
    cli.add_argument("--pilot",action="store_true")
    opts = cli.parse_args()
    opts.out.mkdir(mode=0o700)
    sequence = ORDER[2:4] if opts.pilot else ORDER
    for i,(size,timed) in enumerate(sequence,1):
        print("TRIAL",i,size,timed,flush=True)
        launch(opts.out/str(i),5 if opts.pilot else 60,False,capsule=size,timed=timed)
