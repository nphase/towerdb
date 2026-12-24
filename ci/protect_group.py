# SPDX-License-Identifier: BUSL-1.1
"""Versioned skewed arrivals over mTLS on four native SPDK owners."""
from pathlib import Path
import json
import os
import sys
import tempfile
import time
import uuid

from cache_schedule import history, payload
from capacity_plan import trigger
from durable_report import check
from protect_trial import PAGES
from resume_capacity import HOST, certificates, four_controllers, kill, serve, target
from route_trial import measure
from wide_trial import groups, key

COUNT, CLIENTS, RATE, HOT = 8192, 16, 16000, 512
OWNER_FIELDS = ("keys", "cached_gets", "unplanned_gets", "async_gets", "async_commits", "joined_sets",
                "probe_reads", "ring_async_commits", "ring_async_reads", "ring_reclaim_read_pages",
                "ring_wraps", "ring_data_pages", "ring_retired_pages", "ring_relocated_pages",
                "ring_cleanup_pending", "publishing", "inflight", "commit_generations",
                "pages_written", "nvme_read_commands", "nvme_flush_commands")
FIELDS = ("keys", "shards", "native_mtls", "ring_cache", "cache_mib", "cache_page_hits", "cache_page_misses",
          "ring_start_pct", "pages_read", "pages_written", "storage_refusals", "rejected_commands",
          "durability", "ring", "async_reclaim", "async_probes", "work_budgets", "group_sets", "read_depth")


def owners(info, watched=False):
    fields = OWNER_FIELDS if not watched else tuple(k for k in OWNER_FIELDS if not k.startswith("nvme_"))
    return [{k: info[f"reactor_{i}_{k}"] for k in fields} for i in range(4)]


def run(root, folder, protect, seconds, *, arrivals=False, watch=False, paired=None, queue=None,
        write_clock=None, capsule=None):
    folder.mkdir()
    certificates(root)
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for path in images:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, PAGES*4096)
    opts = dict(limit=4096, nvme_set=four_controllers(root), mtls=(HOST, root))
    options = ["--ring", "--ring-start-pct", "93", "--nvme-stats", "--cache-mib", "4", "--ring-cache",
               "--work-budgets", "--async-probes", "--async-reclaim", "--coalesce-reclaim",
               "--coalesce-reclaim-reads", "--reuse-reclaim-reads", "--group-sets", "8", "--pace-groups",
               "--scale-reclaim", "--rotate-accept", "--adaptive-wake", "--poll-us", "250"]
    if protect:
        options.append("--protect-cache")
    cmd = ["taskset", "-c", "7,10,11" if watch else "10,11", "./latency",
           *(["--trace-arrivals"] if arrivals else []), "--versioned-capacity", "--windows", "--poll-workers",
           "2", *(["--watch-cpu", "7"] if watch else []), "--tls", HOST,
           root/"server-ca.crt", root/"client.crt", root/"client.key", "6502",
           str(CLIENTS), str(RATE), str(seconds), str(COUNT), "8192", str(HOT), "90"]
    live = opts
    if paired:
        check(not arrivals and not watch, "paired driver owns client recording")
        live = dict(opts, mtls=("tower-test", root), expiry_watch=True, request_fd=paired.fd)
    watched = queue is not None and queue.watched
    if queue is not None:
        check(protect and not (arrivals or watch or paired), "invalid queue comparison")
        live = queue.configure(options, cmd, opts)
    with target(root, images, "start",write_clock=write_clock,capsule=capsule) as stats:
        with serve(4, "--initialize", *options, **live) as (proc, client):
            base = client.info()
            before = owners(base, watched)
            check(base["keys"] == 0 and base.get("protect_cache", 0) == protect, "unexpected cache policy")
            initial = stats()
            # Keep per-slot output on tmpfs until the owner and target
            # counters are final. Only the short summary goes to the report.
            if paired:
                result = paired.measure(proc)
            else:
                result = measure(root if arrivals or watched else folder, cmd, proc, capacity=True, timeout=seconds+90)
                if watched:
                    result["case"] = folder.name
            check(not result["status"], "unable to verify every version after refusal")
            until = time.monotonic()+30
            while True:
                info = client.info()
                sample = owners(info, watched)
                if all(not (s["ring_cleanup_pending"] or s["publishing"] or s["inflight"]) and
                       s["ring_data_pages"] < trigger(PAGES, 93) for s in sample):
                    time.sleep(.25)
                    if owners(client.info(), watched) == sample:
                        break
                check(time.monotonic() < until, "cleaner did not settle")
                time.sleep(.01)
            result["info"] = {k: info[k] for k in FIELDS}
            result["info"]["protect_cache"] = info.get("protect_cache", 0)
            result.update(start=before, owners=sample, start_reads=base["pages_read"])
            kill(proc)
        if queue is not None:
            queue.finish(info, result, root, folder)
        final = stats()
        if capsule is not None:
            result["transport"] = stats.transport
            result["target_binary"] = digest_target(write_clock)
        result["device"] = {k: [b-a for a, b in zip(initial[k], final[k], strict=True)] for k in initial}

    versions = history(COUNT, CLIENTS, (paired.rate if paired else RATE)*seconds, HOT, 90)[0]
    with target(root, images, "cold") as stats:
        with serve(4, "--ring", "--ring-start-pct", "95", **opts) as (proc, client):
            cold = client.info()
            check(not cold["cache_mib"] and cold["keys"] == COUNT, "cold population")
            verified = []
            for group in groups(4, COUNT):
                for i in range(0, len(group), 32):
                    part = group[i:i+32]
                    expected = [payload(k, versions[k]) for k in part]
                    check(client.mget([key(k) for k in part]) == expected, "cold version mismatch")
                verified.append(len(group))
            if queue is not None and queue.stream:
                from stream_check import verify
                result["stream"] = verify(folder/"client",client,deadlines=True,timing=True,
                                          wait_bounds=True,population_wait_ms=0)
            kill(proc)
        result.update(checked=sum(verified), verified=verified, recovery_bytes=stats()["bytes_written"])
    if arrivals:
        result["case"] = folder.name
        with (root/"client").open("rb") as src, (folder/"client").open("xb") as summary, \
                (folder/"arrivals").open("xb") as slots:
            for line in src:
                (slots if line.startswith(b"CLIENT ") else summary).write(line)
    (folder/"result").write_text(json.dumps(result, sort_keys=True)+"\n")
    if not paired:
        print(folder.name, sum(s["async_gets"] for s in sample), sum(result["device"]["num_read_ops"]), flush=True)


def digest_target(write_clock):
    from desktop_path import digest
    return digest(Path("./tower_writes" if write_clock else "/opt/spdk/build/bin/nvmf_tgt"))


if __name__ == "__main__":
    os.sched_setaffinity(0, {9})
    if sys.argv[2:] in (["onset"], ["onset-smoke"]):
        pilot = sys.argv[2] == "onset-smoke"
        for seq, watch in enumerate((True,) if pilot else (False, True, True, False), 1):
            with tempfile.TemporaryDirectory() as tmp:
                run(Path(tmp), Path(sys.argv[1])/f"protect-onset-{seq}", True, 4 if pilot else 60,
                    arrivals=True, watch=watch)
        sys.exit(0)
    pilot = sys.argv[2:] == ["smoke"]
    for seq, protect in enumerate((True,) if pilot else (False, True, True, False), 1):
        with tempfile.TemporaryDirectory() as tmp:
            run(Path(tmp), Path(sys.argv[1])/f"protect-group-{seq}", protect, 4 if pilot else 60)
