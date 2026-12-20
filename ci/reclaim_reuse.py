# SPDX-License-Identifier: BUSL-1.1
"""Count cleaner reads against an independent SPDK target and reopen on the other runtime."""
import json
import os
from pathlib import Path
import tempfile
import time
import uuid

from resume_capacity import kill, serve, target
from cleaning_seed import flags
from durable_report import check
from spdk_group import refused

KEYS = 3067  # ceil((4096 - 2 descriptors - 2 wrap - 3 relocation) * .75)


def key(i):
    return i.to_bytes(8, "little")


def value(i):
    # Larger than half a page, with one sealed extent per single SET.
    return key(i) + b"x" * (3000-8)


def run(root, seastar, wide, reuse):
    width = 7 if wide else 4
    commits = (KEYS+width-1)//width
    pages = 1 + 3*KEYS + commits  # init, SET data+descriptor, copies, cleaner descriptors
    generations = 1 + KEYS + commits
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as file:
            os.posix_fallocate(file.fileno(), 0, 4096 * 4096)
    opts = flags(75)
    opts = opts[opts.index("--ring"):] + ["--coalesce-reclaim-reads"]
    if wide:
        opts.append("--wide-reclaim")
    if reuse:
        opts.append("--reuse-reclaim-reads")
    with target(root, images, 0) as counters:
        with serve(1, "--initialize", *opts, limit=4096, seastar=seastar) as (proc, client):
            for i in range(0, KEYS-1, 64):
                with client.pipeline(transaction=False) as pipe:
                    for k in range(i, min(i+64, KEYS-1)):
                        pipe.set(key(k), value(k))
                    check(all(pipe.execute()), "initial SET")
            before = client.info()
            summary = {k: before[k] for k in ("reuse_reclaim_reads", "wide_reclaim", "coalesce_reclaim_reads",
                                              "checkpoints", "keys", "checkpoint_active_pages", "commit_generations")}
            check(before["reuse_reclaim_reads"] == reuse and before["wide_reclaim"] == wide and
                  before["coalesce_reclaim_reads"] and not before["checkpoints"] and
                  before["keys"] == before["checkpoint_active_pages"] == KEYS-1 and
                  before["commit_generations"] == KEYS, f"incorrect initial population {summary}")
            initial = counters()
            check(client.set(key(KEYS-1), value(KEYS-1)), "final SET")
            # Leave towerd idle while reading I/O counts on the target management socket.
            deadline = time.monotonic() + 30
            while counters()["bytes_written"][0] < pages * 4096:
                check(proc.poll() is None and time.monotonic() < deadline, "no idle progress")
                time.sleep(.2)
            time.sleep(.25)  # allow the final descriptor flush to complete
            end = client.info()
            final = counters()
            commands = final["num_read_ops"][0] - initial["num_read_ops"][0]
            logical = sum(min(3*width, KEYS-i) for i in range(0, KEYS, width))
            physical = KEYS if reuse else logical
            check(final["bytes_written"] == [pages*4096, 0, 0, 0] and
                  end["commit_generations"] == generations and end["pages_written"] == pages and
                  end["ring_async_commits"] == end["checkpoints"] == commits and
                  end.get("ring_wide_commits", 0) == (438 if wide else 0) and
                  end["keys"] == KEYS and not end["storage_refusals"], "incomplete idle lap")
            check(final["bytes_read"][0] - initial["bytes_read"][0] == physical*4096 and
                  end["ring_reclaim_read_pages"] == physical and
                  end["ring_reclaim_reused_pages"] == logical-physical and
                  end["ring_async_reads"] == end["checkpoint_reads"] == commands,
                  "unexpected source reads")
            kill(proc)
    with target(root, images, 1) as counters:
        with serve(1, "--ring", "--ring-start-pct", "95", limit=4096, seastar=not seastar) as (proc, client):
            check(client.info()["commit_generations"] == generations, "lost publication")
            for i in range(0, KEYS, 32):
                batch = range(i, min(i+32, KEYS))
                check(client.mget([key(k) for k in batch]) == [value(k) for k in batch], "recovery")
            kill(proc)
        check(counters()["bytes_written"] == [0]*4, "unexpected verification writes")
    print(json.dumps(dict(runtime="seastar" if seastar else "native", verified=KEYS,
                          width=width, reuse=reuse, reads=commands, written=pages, commits=commits,
                          read_pages=physical, reused_pages=logical-physical)), flush=True)


if __name__ == "__main__":
    os.sched_setaffinity(0, {9})
    refused(1, b"--reuse-reclaim-reads requires", "--reuse-reclaim-reads")
    for wider in (False, True):
        for runtime in (False, True):
            for enabled in (False, True):
                with tempfile.TemporaryDirectory() as tmp:
                    run(Path(tmp), runtime, wider, enabled)
