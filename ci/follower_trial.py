# SPDX-License-Identifier: BUSL-1.1
"""Compare serial, parallel and deferred follower checks on restored four-owner rings."""
import argparse
from pathlib import Path
import tempfile

from durable_report import check
from rate_sweep import Case


def follower_flags(mode):
    if mode == "O":
        return follower_flags("D") + ["--publish-during-gets"]
    check(mode in ("S", "P", "D"), "unknown follower policy")
    return (["--group-probes"] if mode != "S" else []) + (["--defer-follower-probes"] if mode == "D" else [])


def follower_snapshot(info, mode, depth):
    check(info["group_probes"] == (mode != "S") and info["defer_follower_probes"] == (mode in ("D", "O"))
          and info["publish_during_gets"] == (mode == "O")
          and info["read_depth"] == depth and info["group_sets"] == 8 and info["async_probes"]
          and info["queued_commit_gets"] and not info["independent_gets"], "different follower settings")
    fields = ["cpu", "probe_reads", "gets_during_probe"]
    if mode != "S":
        fields += ["group_probe_reads", "group_probe_cached", "group_probe_joins"]
    if mode in ("D", "O"):
        fields.append("deferred_follower_probes")
    if mode == "O":
        fields += ["overlap_publications", "overlap_readers", "overlap_unchecked",
                   "overlap_checked_prefix", "overlap_conflicts"]
    return dict(policy=mode, depth=info["read_depth"],
                owners=[{k: info[f"reactor_{i}_{k}"] for k in fields} for i in range(4)])


def cases(extra_slot=False):
    if extra_slot:
        # Retain the 8-SET cap and keep cleaning enabled. Depth 9
        # leaves room for a GET even with seven followers.
        order = ["8PT", "9PT", "9DU", "8DU", "8DT", "9DT", "9PU", "8PU"]
        return [Case(f"{i:02d}-{code}", 8000, 3, True, False,
                     "sockets" if code[2] == "T" else "plain", followers=code[1], follower_depth=int(code[0]))
                for i, code in enumerate(order + order[::-1], 1)]
    # B starts at 75%, C defers past the scheduled writes.
    # T records client and request timings. U leaves both off.
    order = ["BST", "BPT", "BDT", "CDU", "CPU", "CSU",
             "CPT", "CDT", "CST", "BSU", "BDU", "BPU"]
    return [Case(f"{i:02d}-{code}", 8000, 3, True, code[0] == "C",
                 "sockets" if code[2] == "T" else "plain", followers=code[1])
            for i, code in enumerate(order + order[::-1], 1)]


def overlap_cases():
    # D drains reads and O allows a fully verified group to publish.
    order = ["BDT", "BOT", "COU", "CDU", "CDT", "COT", "BOU", "BDU"]
    return [Case(f"{i:02d}-{code}", 8000, 3, True, code[0] == "C",
                 "sockets" if code[2] == "T" else "plain", followers=code[1])
            for i, code in enumerate(order + order[::-1], 1)]


if __name__ == "__main__":
    from live_churn_trial import run

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    mode = cli.add_mutually_exclusive_group()
    mode.add_argument("--extra-slot", action="store_true", help="pair depths 8 and 9 with the same group limit")
    mode.add_argument("--overlap", action="store_true", help="pair read drain with publication during GETs")
    args = cli.parse_args()
    args.output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        run(Path(root), args.output, 16000, 3, 8000, 95, None, sockets=480, owner_window=16,
            sweep=overlap_cases() if args.overlap else cases(args.extra_slot), audit_recovery=True, paired_verifier=True)
