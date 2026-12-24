#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Compare offline_live --cut and live_churn verify-cut JSON with the original interrupted stream."""
import argparse
import json
from pathlib import Path
import sys

import live_cut
import offline_live
from powercheck import require


def compare(log, offline, online):
    with log.open("rb") as stream:
        receipt = live_cut.archived(stream, online["live"])
    # JSON serializes integer offset keys as strings.
    cut = receipt["interrupted"]
    expected = dict(cut, pending={str(k): v for k, v in cut["pending"].items()})
    require(online["interrupted"] == expected and online["live"] == receipt["live"]
            and online["witness_sha256"] == receipt["witness_sha256"], "cut transcript mismatch")
    offline_live.compare_cut(offline, online)
    return cut


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("stream", "offline", "online"):
        p.add_argument(name, type=Path)
    args = p.parse_args()
    try:
        online = json.loads(args.online.read_text())
        cut = compare(args.stream, json.loads(args.offline.read_text()), online)
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
        sys.exit(f"interruption comparison failed: {error}")
    print(json.dumps(dict(complete=False, checked=online["checked"], acknowledged_sets=cut["acknowledged_sets"],
                          pending_sets=len(cut["pending"]), witness_sha256=online["witness_sha256"])))


if __name__ == "__main__":
    main()
