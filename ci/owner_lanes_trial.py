# SPDX-License-Identifier: BUSL-1.1
"""Hold keys, TLS sockets and owner window fixed while changing the assignment of keys."""
import argparse
from pathlib import Path
import tempfile
from rate_sweep import Case


def save_slices(folder, watch, clock):
    import gzip
    import json
    import os
    import struct
    import owner_watch

    row = json.loads((folder/"verified.json").read_bytes())["recovered"]
    origin, = struct.unpack("=q", os.pread(clock, 8, 0))
    duration = row["seconds"] * 10**9 + row["deadlines"]["drain_ns"]
    jobs = []
    records = owner_watch.snapshot(watch, 4, origin, duration, timing=True, slices=jobs)
    with gzip.open(folder/"maintenance.json.gz", "xt", encoding="ascii") as out:
        json.dump(dict(origin=origin, duration=duration, digest=row["digest"], jobs=jobs,
                       bounds=[[r["first"], r["last"]] for r in records]), out)


def cases(pilot=False, maintenance=False):
    # First letter denotes cleaning now or later. Second denotes ordinary
    # mixed sockets or one owner per socket. T records timings, U does not.
    order = ["BAT", "CMT"] if pilot else ["BMT", "BAT", "CAU", "CMU", "CAT", "CMT", "BMU", "BAU"]
    if maintenance:
        order = ["BMS", "BAS", "CAS", "CMS"]
    if not pilot:
        order += order[::-1]
    return [Case(f"{i:02d}-{code}", 8000, 3, True, code[0] == "C",
                 {"S": "slices", "T": "sockets", "U": "plain"}[code[2]], owner_lanes=code[1] == "A")
            for i, code in enumerate(order, 1)]


if __name__ == "__main__":
    from live_churn_trial import run

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--pilot", action="store_true")
    mode.add_argument("--maintenance", action="store_true")
    args = cli.parse_args()
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), args.output, 16000, 3, 8000, 95, None, sockets=480, owner_window=16,
            sweep=cases(args.pilot, args.maintenance), audit_recovery=True, paired_verifier=True)
