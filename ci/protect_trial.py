# SPDX-License-Identifier: BUSL-1.1
"""Compare cache replacement under a fixed 85/15 stream on a disposable ring."""
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import uuid

from capacity_plan import trigger
from durable_report import check
from resume_capacity import kill, serve, target
from route_trial import measure
from wide_trial import key

COUNT = 2048
PAGES = 8192
FIELDS = ("keys", "ring_cache", "cache_mib", "cache_page_hits", "cache_page_misses", "ring_start_pct",
          "cached_gets", "unplanned_gets", "async_gets", "async_commits", "joined_sets", "probe_reads",
          "ring_async_commits", "ring_async_reads", "ring_reclaim_read_pages", "ring_wraps", "ring_gap_pages",
          "commit_generations", "checkpoint_active_pages", "checkpoint_retired_pages", "ring_relocated_pages",
          "nvme_read_commands", "pages_read", "pages_written", "storage_refusals", "rejected_commands",
          "durability", "ring", "async_reclaim", "async_probes", "work_budgets", "group_sets", "read_depth")


def run(root, folder, runtime, hot, mib, protect, *, versioned=False):
    folder.mkdir()
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, PAGES*4096)
    options = ["--ring", "--ring-start-pct", "93", "--nvme-stats", "--cache-mib", str(mib),
               "--ring-cache", "--work-budgets", "--async-probes", "--async-reclaim",
               "--coalesce-reclaim", "--coalesce-reclaim-reads", "--reuse-reclaim-reads",
               "--group-sets", "8", "--pace-groups", "--scale-reclaim"]
    if protect:
        options.append("--protect-cache")
    mode = ["--versioned-capacity","--windows-stream"] if versioned else ["--capacity","--windows"]
    cmd = ["taskset", "-c", "10,11", "./latency", *mode, "--poll-workers",
           "2", "--auth", "6380", "16", "16000", "12" if versioned else "4", str(COUNT), "8192"]
    if hot:
        cmd.extend([str(hot), "90"])
    with target(root, images, "writer") as stats:
        with serve(1, "--initialize", *options, seastar=runtime, limit=4096) as (proc, client):
            base = client.info()
            check(base["keys"] == 0 and base.get("protect_cache", 0) == protect, "cache setup")
            initial = stats()
            result = measure(folder, cmd, proc, capacity=True)
            until = time.monotonic()+15
            while True:
                info = client.info()
                if info["checkpoint_active_pages"]-info["ring_gap_pages"] < trigger(PAGES, 93):
                    time.sleep(.05)
                    later = client.info()
                    if all(later[k] == info[k] for k in ("pages_written", "commit_generations", "nvme_read_commands")):
                        break
                check(time.monotonic() < until, "cleanup did not settle")
                time.sleep(.002)
            final = stats()
            result["device"] = {k: sum(final[k])-sum(initial[k]) for k in initial}
            result["info"] = {k: info[k] for k in FIELDS}
            for k in ("seastar", "protect_cache"):
                result["info"][k] = info.get(k, 0)
            result["start"] = {k: base[k] for k in ("pages_read", "pages_written", "commit_generations", "nvme_read_commands")}
            if versioned:
                from desktop_path import digest
                check(result["status"] == 0, "versioned run refused writes")
                result["info"]["nvme_flush_commands"] = info["nvme_flush_commands"]
                result["client_sha256"] = digest(folder/"client")
                result["binaries"] = {name:digest(Path(name)) for name in ("latency","towerd","towerd_seastar")}
            else:
                check(client.set(key(0), b"z"*8192), "marker write")
            kill(proc)
    with target(root, images, "cold") as stats:
        with serve(1, "--ring", "--ring-start-pct", "95", seastar=not runtime, limit=4096) as (proc, client):
            cold = client.info()
            check(not cold["cache_mib"] and cold["keys"] == COUNT, "cold population")
            if versioned:
                from stream_check import verify
                result["stream"] = verify(folder/"client",client,deadlines=True,timing=True,
                                          wait_bounds=True,population_wait_ms=0)
            else:
                for i in range(0, COUNT, 32):
                    ids = range(i, i+32)
                    expected = [b"z"*8192 if not k else k.to_bytes(8, "little") + b"x"*8184 for k in ids]
                    check(client.mget([key(k) for k in ids]) == expected, "cold recovery")
            kill(proc)
        result.update(checked=COUNT, reopened=cold["commit_generations"],
                      cold_seastar=cold.get("seastar", 0), recovery_bytes=sum(stats()["bytes_written"]))
    (folder/"result").write_text(json.dumps(result, sort_keys=True)+"\n")
    print(folder.name, info["async_gets"], info["cached_gets"], result["device"]["num_read_ops"], flush=True)


if __name__ == "__main__":
    os.sched_setaffinity(0, {9})
    if sys.argv[2:] == ["--versioned"]:
        os.environ["PATH"] = "/opt/spdk/scripts:"+os.environ["PATH"]
        up = [p.parent.name for p in Path("/sys/class/net").glob("*/flags") if int(p.read_text(),16)&1]
        check(Path("/.dockerenv").is_file() and up == ["lo"],"use the isolated Linux container")
        out = Path(sys.argv[1])
        out.mkdir(mode=0o700)
        for runtime in (False,True):
            with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp:
                run(Path(tmp),out/f"cross-{int(runtime)}",runtime,128,4,True,versioned=True)
        sys.exit(0)
    for runtime in (False, True):
        for hot, mib in ((128, 4), (0, 4)):
            for seq, protect in enumerate((False, True, True, False), 1):
                name = f"protect-{int(runtime)}-{hot}-{mib}-{seq}"
                with tempfile.TemporaryDirectory() as tmp:
                    run(Path(tmp), Path(sys.argv[1])/name, runtime, hot, mib, protect)
                if sys.argv[2:] == ["pilot"] and seq == 2:
                    sys.exit(0)
