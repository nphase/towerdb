# SPDX-License-Identifier: BUSL-1.1
"""Move the first cleaning threshold across identical four-owner images."""
import argparse
from pathlib import Path
import tempfile

from rate_sweep import Case


def thresholds(case, deferred):
    if (case.trigger not in ("all", "none", "0", "1", "2", "3") or
            case.no_clean != (case.trigger == "none") or not 75 < deferred <= 95):
        raise ValueError("invalid trigger comparison")
    return [75 if case.trigger in ("all", str(i)) else deferred for i in range(4)]


def cases(advance=False):
    # Rotate the deferred owners. Run the same binary with timing off
    # and reverse the entire sequence to expose ordering effects.
    order = ["3S", "1S", "0U", "2U", "NS", "AS", "3U", "1U", "0S", "2S", "NU", "AU"]
    if advance:
        order = ["3IS", "3MS", "AMU", "AIU", "3IU", "3MU", "AMS", "AIS"]
    return [Case(f"{i:02d}-{code}", 8000, 3, True, code[0] == "N",
                 "slices" if code[-1] == "S" else "plain",
                 trigger={"A": "all", "N": "none"}.get(code[0], code[0]),
                 resume={"I": "independent", "M": "maintenance"}.get(code[1]))
            for i, code in enumerate(order + order[::-1], 1)]


def guards():
    """Exercise option validation with no live controller."""
    import subprocess
    from durable_report import check
    from spdk_group import command, env

    def rejected(cmd, message):
        p = subprocess.run(cmd, capture_output=True, env=env, timeout=10)
        check(p.returncode == 1 and message in p.stderr, "wrong trigger guard")

    cmd = command(4, "--ring", "--mtls-bind", "127.0.0.1", "--async-reclaim",
                  "--ring-start-pct", "92", nvme_set="absent-fixture")
    select = ["--trial-clean-owner", "1"]
    rejected(cmd+select, b"unknown option")
    cmd[3] = "./towerd_trigger"
    for s in ("0", "5"):
        rejected(cmd+["--trial-clean-owner", s], b"invalid numeric option")
    rejected(cmd+select+select, b"select one trial owner")
    bind = cmd.index("--mtls-bind")
    for invalid in (cmd+["--initialize"], cmd[:-1]+["75"], cmd[:bind]+cmd[bind+2:]):
        rejected(invalid+select, b"trigger trial requires")


if __name__ == "__main__":
    from live_churn_trial import run

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--advance", action="store_true", help="compare independent GETs during maintenance")
    args = cli.parse_args()
    guards()
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), args.output, 16000, 3, 8000, 95, None, sockets=480, owner_window=16,
            sweep=cases(args.advance), audit_recovery=True, paired_verifier=True)
