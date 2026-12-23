# SPDX-License-Identifier: BUSL-1.1
"""Verify a full cleanup lap with or without foreground reads on both Linux runtimes."""
import argparse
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

KEYS = 1023
# 1 initialization page, 146 conditional groups, 1 final SET, a full
# relocation lap of 256 publications, and 2 copies of each data extent.
PAGES = 1 + 146 + 1 + 256 + 2 * KEYS * 3


def key(i):
    return i.to_bytes(8, "little")


def value(i):
    return key(i) + b"x" * (8192-8)


def run(root, seastar, combine=False, paced=False, wide=False, priority=False, duty=False,
        idle_ms=0, read_duty=0, reads=False, feedback=False):
    # 1,023 extents fit 146 full seven-extent slices and one tail.
    # Each full slice has two read runs. The relocation output wraps
    # after 341 extents, splitting one five-plus-two slice into three runs.
    commits = 147 if wide else 256
    pages = PAGES - 256 + commits
    generations = 148 + commits
    images = {root/f"disk{i}": uuid.uuid4() for i in range(4)}
    for image in images:
        with image.open("xb") as file:
            os.posix_fallocate(file.fileno(), 0, 4096 * 4096)
    opts = flags(75)
    opts = opts[opts.index("--ring"):]
    opts += (["--reclaim-duty-pct", "25"] if duty else
             ["--pace-reclaim"] if paced else ["--reclaim-pause-us", "4000"])
    if idle_ms:
        opts.extend(["--reclaim-idle-ms", str(idle_ms)])
    if feedback:
        opts.append("--reclaim-feedback")
    if read_duty:
        opts.extend(["--reclaim-read-duty-pct", str(read_duty)])
    if wide:
        opts.append("--wide-reclaim")
    if priority:
        opts.append("--yield-reclaim")
    if combine:
        opts.append("--coalesce-reclaim-reads")
    with target(root, images, 0) as counters:
        with serve(1, "--initialize", *opts, limit=2048, seastar=seastar) as (proc, client):
            for i in range(0, KEYS-1, 7):
                check(client.msetnx({key(k): value(k) for k in range(i, i+7)}), "failed initial group")
            before = client.info()
            check(before["pace_reclaim"] == paced and before["reclaim_pause_us"] == (0 if paced or duty else 4000)
                  and before["reclaim_idle_ms"] == idle_ms and before["reclaim_read_duty_pct"] == read_duty
                  and before["reclaim_duty_pct"] == (25 if duty else 0)
                  and not before["checkpoints"] and before["keys"] == KEYS-1
                  and before["checkpoint_active_pages"] == 3066,
                  "started cleaning too soon")
            initial = counters()
            issued = time.monotonic_ns()
            check(client.set(key(KEYS-1), value(KEYS-1)), "final SET")
            # Only the read control sends commands during cleanup.
            # Both modes inspect SPDK over its separate management socket.
            gets = 0
            start = time.monotonic_ns()
            while True:
                writes = counters()["bytes_written"]
                if writes[0] >= pages * 4096:
                    break
                check(proc.poll() is None and time.monotonic_ns()-start < 30*10**9, "no idle progress")
                if reads:
                    until = time.monotonic() + .2
                    while time.monotonic() < until:
                        i = gets % KEYS
                        check(client.get(key(i)) == value(i), "GET during cleanup")
                        gets += 1
                else:
                    time.sleep(.2)
            elapsed = time.monotonic_ns()-start
            check(writes == [pages*4096, 0, 0, 0], "unexpected physical writes")
            # A descriptor write can still be waiting on its final barrier.
            time.sleep(.25)
            end = client.info()
            final = counters()
            # A GET of a staged relocation can be answered inline, even
            # with no cache. Only submitted GETs consume controller reads.
            async_gets = end["async_gets"] - before["async_gets"]
            inline = end["ring_inline_gets"] - before["ring_inline_gets"]
            check(0 <= inline <= gets and async_gets + inline == gets and not end["cache_mib"],
                  "GET accounting during cleanup")
            ops = final["num_read_ops"][0] - initial["num_read_ops"][0]
            read_bytes = final["bytes_read"][0] - initial["bytes_read"][0]
            commands = ops - async_gets
            check(commands == ((293 if wide else 256) if combine else KEYS) and
                  read_bytes == 3 * (KEYS + async_gets) * 4096 and
                  end["coalesce_reclaim_reads"] == int(combine) and
                  end["ring_async_reads"] == end["checkpoint_reads"] == commands and
                  end["ring_async_reads_saved"] == KEYS - commands,
                  f"unexpected source reads {commands=} {gets=} {read_bytes=} {async_gets=} {inline=}")
            check(end["ring_async_commits"] == end["checkpoints"] == commits and
                  end["commit_generations"] == generations and end["pages_written"] == pages and
                  end["keys"] == KEYS and not end["storage_refusals"], "incomplete idle lap")
            check(end["wide_reclaim"] == wide and end.get("ring_wide_commits", 0) == (146 if wide else 0),
                  "wrong automatic width")
            check(end["yield_reclaim"] == priority and ("ring_reclaim_yields" in end) == priority
                  and not end.get("ring_reclaim_yields", 0), "idle workload yielded to a missing SET")
            pacing = dict(yields=0) if priority else {}
            check(end["reclaim_feedback"] == feedback and
                  ("ring_reclaim_extended" in end) == ("ring_reclaim_shortened" in end) == feedback,
                  "wrong feedback configuration")
            if feedback:
                extended, shortened = end["ring_reclaim_extended"], end["ring_reclaim_shortened"]
                check(extended > 0 and shortened > 0 and extended + shortened <= commits - 1,
                      "missing growth weight adjustment")
                pacing.update(extended=extended, shortened=shortened)
            check(end["ring_async_writes"] == (294 if wide else 257), "wrong wrapped output runs")
            if wide:
                pacing.update(wide=end["ring_wide_commits"])
            if read_duty:
                pauses = end["ring_reclaim_read_pauses"]
                ns = end["ring_reclaim_read_pause_ns"]
                check(bool(gets) == bool(pauses) == reads and pauses <= min(gets, commits - 1)
                      and pauses <= ns <= 10_000_000 * pauses, "invalid read pauses")
                pacing.update(read_duty_pct=read_duty, gets=gets, pauses=pauses, pause_ns=ns,
                              async_gets=async_gets, inline=inline, target_reads=ops, target_bytes=read_bytes)
            if paced or duty:
                reasons = {k: end[f"ring_reclaim_{k}"] for k in ("growth", "timer", "pressure")}
                check(reasons == dict(growth=0, timer=commits-1, pressure=0) and
                      (duty or idle_ms or elapsed >= (1 if wide else 2)*10**9), "idle relocation did not wait for the timer")
                if idle_ms:
                    check(start + elapsed - issued >= idle_ms*10**6, "early idle drain")
                    pacing.update(idle_ms=idle_ms)
                pacing.update(reasons)
                if duty:
                    pacing.update(duty_pct=end["reclaim_duty_pct"])
            kill(proc)
    with target(root, images, 1) as counters:
        with serve(1, "--ring", "--ring-start-pct", "95", limit=2048) as (proc, client):
            check(client.info()["commit_generations"] == generations, "lost publication")
            for i in range(0, KEYS, 32):
                batch = range(i, min(i + 32, KEYS))
                check(client.mget([key(k) for k in batch]) == [value(k) for k in batch], "recovery")
            kill(proc)
        check(counters()["bytes_written"] == [0]*4, "unexpected verification writes")
    print(json.dumps(dict(runtime="seastar" if seastar else "native", verified=KEYS,
                          combined=combine, reads=commands, pages=pages,
                          commits=end["ring_async_commits"], observed_ns=elapsed,
                          writes=end["ring_async_writes"], **pacing)), flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--compare-reads", action="store_true")
    pace = cli.add_mutually_exclusive_group()
    pace.add_argument("--pace-reclaim", action="store_true")
    cli.add_argument("--reclaim-feedback", action="store_true")
    pace.add_argument("--duty", action="store_true")
    cli.add_argument("--reclaim-idle-ms", type=int, default=0)
    cli.add_argument("--read-duty", action="store_true", help="test a 50% duty after overlapping GETs")
    cli.add_argument("--wide-reclaim", action="store_true")
    cli.add_argument("--yield-reclaim", action="store_true")
    args = cli.parse_args()
    check(not args.reclaim_feedback or args.pace_reclaim, "feedback needs page pacing")
    check(not args.reclaim_idle_ms or (args.pace_reclaim and 1 <= args.reclaim_idle_ms <= 1000),
          "idle drain requires page pacing and 1 to 1000 ms")
    check(not args.read_duty or args.reclaim_idle_ms, "read duty needs an idle interval")
    os.sched_setaffinity(0, {9})
    refused(1, b"--reclaim-pause-us requires", "--reclaim-pause-us", "4000")
    for value_us in ("0", "10001"):
        refused(1, b"invalid numeric option", "--reclaim-pause-us", value_us)
    refused(1, b"--coalesce-reclaim-reads requires", "--coalesce-reclaim-reads")
    refused(1, b"--yield-reclaim requires", "--yield-reclaim")
    refused(1, b"--yield-reclaim requires", "--ring", "--async-reclaim", "--yield-reclaim")
    refused(1, b"--yield-reclaim requires", "--ring", "--async-reclaim", "--yield-reclaim",
            "--group-sets", "2", "--work-budgets")
    refused(1, b"--wide-reclaim requires", "--wide-reclaim")
    refused(1, b"--reclaim-read-duty-pct requires", "--reclaim-read-duty-pct", "50")
    refused(1, b"--reclaim-idle-ms requires", "--reclaim-idle-ms", "100")
    for invalid in ("0", "1001", "-1"):
        refused(1, b"invalid numeric option", "--reclaim-idle-ms", invalid)
    refused(1, b"--pace-reclaim requires", "--pace-reclaim")
    refused(1, b"--reclaim-feedback requires", "--reclaim-feedback")
    refused(1, b"--pace-reclaim requires", "--ring", "--async-reclaim", "--pace-reclaim",
            "--reclaim-pause-us", "1")
    for pct in ("0", "100", "-1", "50.0"):
        refused(1, b"invalid numeric option", "--reclaim-duty-pct", pct)
        refused(1, b"invalid numeric option", "--reclaim-read-duty-pct", pct)
    refused(1, b"--reclaim-duty-pct requires", "--reclaim-duty-pct", "25")
    for other in (["--pace-reclaim"], ["--reclaim-pause-us", "1"]):
        refused(1, b"--reclaim-duty-pct requires", "--ring", "--async-reclaim",
                "--reclaim-duty-pct", "25", *other)
    for runtime in (False, True):
        for combine in ((False, True) if args.compare_reads else (False,)):
            for reads in ((False, True) if args.read_duty else (False,)):
                with tempfile.TemporaryDirectory() as tmp:
                    run(Path(tmp), runtime, combine, args.pace_reclaim, args.wide_reclaim, args.yield_reclaim,
                        args.duty, args.reclaim_idle_ms, 50 if args.read_duty else 0, reads, args.reclaim_feedback)
