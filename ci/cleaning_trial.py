# SPDX-License-Identifier: BUSL-1.1
"""Restore a disposable copy of a sealed baseline and replay a scheduled mixed workload."""
import argparse
import json
import os
from pathlib import Path
import shutil
import tempfile
import uuid

from cleaning_seed import certificates, checksum, command, flags, kill, options, serve, target
from durable_report import check
from file_cycle_trial import issue, recover
from owner_watch import read_timing, recorder, snapshot


def run(folder, root, path, trigger, pause, timing=False):
    seed = json.loads((folder/"seed.json").read_text())
    count, seconds = seed["count"], seed["seconds"]
    check(count in (16000, 1000000) and len(seed["uuids"]) == 4, "unexpected seed")
    print("restoring", path.name, count, trigger, flush=True)
    images = {}
    hashes = []
    for i, ident in enumerate(seed["uuids"]):
        source, copy = folder/f"disk{i}", root/f"disk{i}"
        check(source.stat().st_size == seed["pages"]*4096, "seed size")
        with source.open("rb") as src, copy.open("xb") as dst:
            shutil.copyfileobj(src, dst, 4 << 20)
            dst.flush()
            os.fsync(dst.fileno())
        hashes.append(checksum(copy))
        check(hashes[-1] == seed["sha256"][i], "mismatched image copy")
        images[copy] = uuid.UUID(ident)
    certificates(root)
    opts = options(root, count)
    print("opening", count, flush=True)
    server_flags = flags(trigger)
    if pause:
        server_flags.extend(["--reclaim-pause-us", str(pause)])
    with recorder(4, timing=timing) as fd:
        with target(root, images, 0) as media:
            with serve(4, *server_flags, watch_fd=fd, **opts) as (proc, client):
                before_io = media()
                check(sum(before_io["bytes_written"]) == 0, "unexpected writes on open")
                result = issue(path, root, client, count, seconds, 3000,
                               command=command(root, count, seconds, False))
                kill(proc)
            after_io = media()
        result.update(written=after_io["bytes_written"], initial=seed["initial"], restored=hashes,
                      seed=seed, opening=before_io, closed=after_io, coherent_info=True)
        row = recover(path, root, images, opts, result)
        row["owner_watch"] = snapshot(fd, 4, row["start_ns"], seconds*10**9, timing=timing)
        if timing:
            row["owner_timing"] = read_timing(fd, 4, row["start_ns"], seconds*10**9,
                                              row["owner_watch"])
    check(row["before"].get("reclaim_pause_us", 0) == row["end"].get("reclaim_pause_us", 0) == pause,
          "unexpected pause setting")
    (path/"verified.json").write_text(json.dumps(row, separators=(",", ":")) + "\n")
    print("verified", path.name, row["checked"], row["end"]["checkpoints"], flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("seed", type=Path)
    cli.add_argument("output", type=Path)
    cli.add_argument("trigger", type=int, choices=(75, 95))
    cli.add_argument("--reclaim-pause-us", type=int, default=0, choices=range(1, 10001), metavar="N")
    cli.add_argument("--owner-timing", action="store_true", help="count 250 us overruns by owner and second")
    args = cli.parse_args()
    check(args.output.name.startswith("cycle-match-"), "use a fresh cycle-match- directory")
    args.output.mkdir()
    os.sched_setaffinity(0, {9})
    with tempfile.TemporaryDirectory(dir=args.seed.parent) as tmp:
        run(args.seed, Path(tmp), args.output, args.trigger, args.reclaim_pause_us, args.owner_timing)
