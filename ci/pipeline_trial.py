# SPDX-License-Identifier: BUSL-1.1
"""Scheduled 85/15 traffic on twenty persistent TLS connections."""
import argparse
import os
from pathlib import Path
import subprocess
import sys

from durable_report import check
from endpoint_trial import run
from step_trial import RATE, SECONDS, KEYS
import step_trial

# Four visits per depth. Each timing position sees both orders.
DEPTHS = (0,16, 1,4, 4,1, 16,0, 16,0, 4,1, 1,4, 0,16)
HOST_DEPTHS = (0,1,4,16,16,4,1,0)
RATES = ((4000,0),(8000,4),(4000,4),(8000,0))
RATES += RATES[::-1]


def cases():
    return [(f"cycle-pipeline-{i}-{depth}", "plain", ["--poll-us","250"])
            for i,depth in enumerate(DEPTHS,1)]


def desktop_cases(lower_rates):
    if lower_rates:
        return [(f"cycle-pipeline-load-{i}-{rate}-{depth}", "macos", "plain")
                for i,(rate,depth) in enumerate(RATES,1)]
    return [(f"cycle-pipeline-host-{i}-{depth}", "macos", "plain")
            for i,depth in enumerate(HOST_DEPTHS,1)]


def issue(folder, certs, binary, port, secret, place, mode, *, host="127.0.0.1", announce=True, arrival_fd=None):
    check(place in ("macos","linux") and mode == "plain" and announce and arrival_fd is None, "client mode")
    depth = int(folder.name.split("-")[-1])
    rate = int(folder.name.split("-")[-2]) if folder.name.startswith("cycle-pipeline-load-") else RATE
    flags = ["--pipeline-depth",str(depth)] if depth else []
    cmd = ["taskset","-c","10,11"] if place == "linux" else []
    cmd += [binary,"--trace-client","--churn-ms","100","--windows",*flags,"--poll-workers","2",
            "--announce-start","--tls",host,certs/"server-ca.crt",certs/"client.crt",certs/"client.key",
            str(port),"20",str(rate),str(SECONDS),str(KEYS)]
    with (folder/"client").open("xb") as log:
        subprocess.run(cmd,env=dict(os.environ,TOWER_PASSWORD=secret),stdout=log,check=True,timeout=145)


if __name__ == "__main__" and sys.argv[1:] in (["--guest"],["--pilot-guest"]):
    sys.path.extend(["/src/tests","/src/tools"])
    step_trial.guest(sys.argv[1] == "--pilot-guest",schedule=desktop_cases)
elif __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output",type=Path)
    cli.add_argument("--desktop",type=Path,help="Linux build directory for the macOS client comparison")
    cli.add_argument("--lower-rates",action="store_true",help="repeat the desktop route at 4000 and 8000/s")
    args = cli.parse_args()
    if args.lower_rates and not args.desktop:
        cli.error("--lower-rates requires --desktop")
    if args.desktop:
        step_trial.run(args.desktop.resolve(),args.output.resolve(),args.lower_rates,schedule=desktop_cases,
                       client_run=issue,script="pipeline_trial.py")
    else:
        run(args.output,cases(),True,witness=True,meter=True,client_run=issue)
