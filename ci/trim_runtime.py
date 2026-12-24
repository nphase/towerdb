# SPDX-License-Identifier: BUSL-1.1
"""Replace a complete key range in log order on native and Seastar owners."""
import json
import os
from pathlib import Path
import tempfile
import time
import uuid

from compact_collision import OPTIONS
from capacity_plan import trigger
from durable_report import check
from join_burst import COUNT, ROUNDS, key, value
from resume_capacity import kill, serve, target


def run(root, runtime, trim, *, pressure=None, pace=False, pct=75):
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, 512*4096)
    def replace(c, version):
        for i in range(0, COUNT, 6):
            check(c.mset({key(k): value(k, version) for k in range(i, i+6)}), "MSET failed")
            # This fixture measures work per publication. A second 18-page
            # batch can outrun four-extent cleanup on a tiny namespace.
            until = time.monotonic()+15
            while c.info()["checkpoint_active_pages"] >= trigger(512, 75):
                check(time.monotonic() < until, "cleaner fell behind")
                time.sleep(.001)

    with target(root, images, "seed"):
        with serve(1, *OPTIONS, "--initialize", limit=COUNT) as (proc, client):
            replace(client, 0)
            check(client.info()["checkpoint_active_pages"] == COUNT*3, "wrong seed")
            kill(proc)

    options = ["--trim-prefix"] if trim else []
    if pace:
        options.append("--pace-groups")
    if pct != 75:
        options.extend(["--ring-start-pct", str(pct)])
    expected = [ROUNDS]*COUNT
    extra = {}
    with target(root, images, "hot") as stats:
        with serve(1, *OPTIONS, "--word-index", "--coalesce-reclaim-reads", "--reuse-reclaim-reads",
                   *options, limit=COUNT, seastar=runtime) as (proc, client):
            start = client.info()
            initial = stats()
            check(start.get("trim_prefix", 0) == trim and start["word_index"] == 1 and
                  start.get("prefix_bytes_per_shard", 0) == 128*trim, "wrong prefix mode")
            if pressure:
                expected, extra = pressure(client, pace)
            else:
                for version in range(1, ROUNDS+1):
                    replace(client, version)
            until = time.monotonic()+15
            while True:
                info = client.info()
                if info["checkpoint_active_pages"] < trigger(512, pct):
                    time.sleep(.1)
                    later = client.info()
                    if all(later[k] == info[k] for k in ("pages_written", "commit_generations",
                                                           "nvme_read_commands", "ring_async_commits")):
                        break
                check(time.monotonic() < until, "cleaner did not settle")
                time.sleep(.005)
            check(info["storage_refusals"] == extra.get("refused", 0), "wrong refusal count")
            if pressure:
                check(info["ring_start_pct"] == pct and info["pace_groups"] == pace, "wrong batch options")
                extra.update(pct=pct, extra=info["ring_extra_slices"], runs=info["ring_extra_runs"],
                             limit=info["ring_limit_hits"], max_extra_ns=info["ring_extra_max_ns"],
                             batches=info["mset_commits"])
            kill(proc)
        final = stats()
        reads = sum(final["num_read_ops"]) - sum(initial["num_read_ops"])
        written = sum(final["bytes_written"]) - sum(initial["bytes_written"])
        check(reads == info["nvme_read_commands"] - start["nvme_read_commands"]
              and written == (info["pages_written"]-start["pages_written"])*4096,
              "controller and engine counts disagree")
    with target(root, images, "cold") as stats:
        with serve(1, "--ring", "--ring-start-pct", "95", limit=COUNT, seastar=not runtime) as (proc, client):
            for k in range(COUNT):
                check(client.get(key(k)) == value(k, expected[k]) and client.pttl(key(k)) == -1, "wrong final value")
            kill(proc)
        check(not any(stats()["bytes_written"]), "changed image on recovery")
    return dict(seastar=runtime, trim=trim, reads=reads, written=written, checked=COUNT, **extra,
                pages=info["checkpoint_active_pages"], cleanings=info["ring_async_commits"],
                wraps=info["ring_wraps"], commits=info["commit_generations"]-start["commit_generations"],
                trimmed=[info.get("ring_trim_"+name, 0) for name in ("commits","extents","pages")])


if __name__ == "__main__":
    for runtime in (False, True):
        for trim in ((True, False) if runtime else (False, True)):
            with tempfile.TemporaryDirectory() as name:
                print(json.dumps(run(Path(name), runtime, trim), sort_keys=True), flush=True)
