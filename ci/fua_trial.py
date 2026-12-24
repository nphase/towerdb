# SPDX-License-Identifier: BUSL-1.1
"""Compare a separate flush with a synchronous descriptor on a private SPDK target."""
import argparse
import json
from pathlib import Path
import tempfile

from cleaning_seed import checksum
from durable_report import check
from live_churn_trial import run


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    kind = cli.add_mutually_exclusive_group()
    kind.add_argument("--pilot", action="store_true")
    kind.add_argument("--pair", action="store_true", help="trace two full minutes with initiator counters")
    args = cli.parse_args()
    check(Path("/.dockerenv").exists(), "use the disposable allocator image")
    args.output.mkdir()
    order = "AP" if args.pilot or args.pair else "APpaapPA"
    binaries = {p: checksum(Path(p)) for p in ("tower_flush", "towerd", "towerctl", "latency")}
    setup = dict(binaries=binaries, order=order, nvme_stats=args.pair)
    (args.output/"setup.json").write_text(json.dumps(setup)+"\n")
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), args.output, 16000, 3 if args.pilot else 60, 3000, 95, None,
            flush_order=order, coalesce_mset=True, nvme_stats=args.pair)
