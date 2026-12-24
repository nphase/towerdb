# SPDX-License-Identifier: BUSL-1.1
"""Interrupt live TLS traffic on one disposable SPDK namespace. Reopen with both runtimes."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from interrupted_image import active, check_expiry, check_values, records
from cleaning_seed import checksum, flags
from durable_report import check
from network_trial import ROOT, process, wait_port
from resume_capacity import HOST, LOADER, TRANSPORT, certificates, env, kill, serve, target
import capacity_journal
import live_cut
import offline_live
from recovery_audit import cut_start


KEYS = 1000
FIRST = 100_000_000_000 - KEYS
PAGES = 4096
RATE = 1600
# Two descriptors, two wrap pages and three relocation pages.
REOPEN_AT = ((PAGES - 7)*95 + 99)//100
TOOL = LOADER.with_name("live_churn.py")


def interrupt(proc, client, args, log, window, headroom):
    cmd = ["taskset", "-c", "10,11,12", sys.executable, "-B", TOOL, "run", *args,
           "--latency", "./latency", "--rate", str(RATE), "--seconds", "12",
           "--ttl-ms", "100" if window == 8 else "0", "--pin-workers", "--prepare-values"]
    cmd += ["--read-seconds", "2"] if window == 8 else ["--sockets", "60"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env) as runner:
        try:
            end = time.monotonic() + 90
            sampled = []
            while runner.poll() is None and time.monotonic() < end:
                if log.exists() and f"WINDOW second={window} ".encode() in log.read_bytes():
                    before = client.info()
                    sampled.append(before["checkpoint_active_pages"])
                    # Online recovery at 95% may itself start cleanup.
                    # Allow room for expiry publications while keeping
                    # the client running until the actual interruption.
                    if not headroom or sampled[-1] <= PAGES*90//100:
                        break
                time.sleep(.005)
            else:
                raise ValueError("missed interruption during live traffic")
            kill(proc)
            out, err = runner.communicate(timeout=20)
            if not (runner.returncode and not out and b"sealed for verify-cut" in err):
                sys.stderr.buffer.write(err)
                raise ValueError("live client did not record the expected disconnect")
        finally:
            if runner.poll() is None:
                kill(runner)
    check(before["storage_refusals"] == before["cache_mib"] == 0 and before["checkpoints"] > 0,
          "expected uncached churn with cleaning and no storage refusals")
    return dict(info(before), storage_refusals=before["storage_refusals"], cache_mib=before["cache_mib"],
                first_sample_pages=sampled[0], samples=len(sampled), headroom=headroom)


def info(row):
    return {k: row[k] for k in ("keys", "checkpoint_active_pages", "pages_written", "checkpoints",
                               "commit_generations", "reactor_expired", "pages_read")}


def snapshot(action, source, dest, *extra, expect=None):
    cmd = ["taskset", "-c", "2", sys.executable, "-B", LOADER.with_name("snapshot.py"), action,
           source, dest, "--towerctl", "./towerctl", "--shards", "1", "--keys", "2048", *extra]
    result = subprocess.run(cmd, capture_output=True, timeout=90, text=True)
    if expect is None:
        check(result.returncode == 0 and "verified 1 shards" in result.stdout, result.stderr)
    else:
        check(result.returncode and expect in result.stderr, "missing restore rejection")


def replace(root, images, backup, original, offline):
    # Restart with four disposable namespaces but omit the source file
    # entirely. Only controller 2 is the install destination.
    blank = root/"spare"
    with blank.open("xb") as f:
        os.posix_fallocate(f.fileno(), 0, PAGES * 4096)
    spare = {blank: uuid.uuid4(), **dict(list(images.items())[1:])}
    second = TRANSPORT + ".2"
    manifest = checksum(backup/"data/manifest.json")
    export = root/"repeat"
    with target(root, spare, 4) as counters:
        snapshot("restore-tcp", backup, second, "--expect-serial", "TOWER0001", expect="serial mismatch")
        check(not any(counters()["bytes_written"]), "serial mismatch wrote to the replacement")
        start = time.monotonic_ns()
        snapshot("restore-tcp", backup, second, "--expect-serial", "TOWER0002")
        elapsed = time.monotonic_ns()-start
        installed = counters()
        # The marker and final descriptor each take one page. The
        # published data excludes the skipped pages at the wrap.
        gap = active(original)[3]
        written = (offline["pages"] - gap + 2)*4096
        check(installed["bytes_written"] == [0, written, 0, 0]
              and installed["bytes_read"][1] >= PAGES*4096, "wrong replacement traffic")
        snapshot("restore-tcp", backup, second, "--expect-serial", "TOWER0002", expect="not entirely zero")
        snapshot("backup-tcp", second, export)
        check(counters()["bytes_written"] == installed["bytes_written"], "unexpected replacement writes")
    installed_path = list(spare)[1]
    live = installed_path.read_bytes()
    repeated = checksum(export/"data/manifest.json")
    check(manifest == repeated == checksum(backup/"data/manifest.json")
          and live == (backup/"data/db.1.0").read_bytes()
          and records(original, offline) == records(live, offline), "restored image differs from backup")
    return spare, second, dict(restore_ns=elapsed, installed_bytes=written, gap_pages=gap,
                               manifest_sha256=manifest, reexport_sha256=repeated,
                               replacement_sha256=checksum(installed_path))


def run(root, out, writer, window, replacement):
    certificates(root)
    # Both single-owner servers use the same authenticated loopback backend.
    # Seastar does not have the native TLS listener.
    settings = dict(os.environ, TOWER_TLS_LISTEN=HOST + ":6502", TOWER_LOCAL_PORT="6380",
                    TOWER_SERVER_PEM=str(root/"server.pem"), TOWER_CLIENT_CA=str(root/"client-ca.crt"))
    with process(["taskset", "-c", "3", "haproxy", "-db", "-f", ROOT/"deploy/haproxy.cfg"],
                 proxy=True, env=settings, stdout=sys.stderr) as proxy:
        wait_port(HOST, 6502, 10, proxy)
        return compare(root, out, writer, window, replacement)


def compare(root, out, writer, window, replacement):
    paths = [root/f"disk{i}" for i in range(4)]
    images = {path: uuid.uuid4() for path in paths}
    for path in paths:
        with path.open("xb") as f:
            os.posix_fallocate(f.fileno(), 0, PAGES * 4096)
    opts = flags(76)
    opts = opts[opts.index("--ring"):] + ["--pace-reclaim", "--reclaim-idle-ms", "100"]
    witness, log = root/"ids.db", out/"stream.txt"
    host = [HOST, "6502", root]
    args = [witness, log, *host]
    options = dict(startup=45, limit=2048, allowed=(2,))
    with target(root, images, 0) as counters:
        with serve(1, "--initialize", *opts, seastar=writer == "seastar", **options) as (proc, client):
            loaded = json.loads(subprocess.check_output(
                [sys.executable, "-B", LOADER, "load", witness, *host, "--first", str(FIRST),
                 "--count", str(KEYS), "--checkpoint-keys", "147", "--msetnx"], env=env, timeout=60))
            check(loaded["written"] == KEYS, "incomplete preload")
            before = interrupt(proc, client, args, log, window, replacement)
        written = counters()["bytes_written"]
    check(written[0] > PAGES * 4096 and not any(written[1:]), "unexpected controller traffic")
    # The target is gone. Save the only used namespace before either
    # recovery. Keep the same UUID and restart the target for each copy.
    source = root/"interrupted"
    paths[0].rename(source)
    digest = checksum(source)
    # A stopped inspection must leave the image byte-for-byte unchanged.
    # Online readers can publish expiry tombstones, even without SETs.
    shutil.copyfile(source, paths[0])
    with target(root, images, 3) as counters:
        raw = subprocess.check_output(["taskset", "-c", "2", "./towerctl", "verify-tcp",
                                       TRANSPORT, "1", "2048"], timeout=45)
        stopped = cut_start(out, witness, counters, "tcp", TRANSPORT, 1, 2048)
        if replacement:
            snapshot("backup-tcp", TRANSPORT, root/"backup")
        offline_stats = counters()
    check(raw.startswith(b"owner=0 format=TOWERR02 ") and checksum(paths[0]) == digest
          and offline_stats["bytes_read"][0] > 0 and not any(offline_stats["bytes_written"]),
          "offline verification changed the interrupted database")
    offline = {k: int(v) for k, v in (field.split("=") for field in raw.decode().split()[2:])}
    original = source.read_bytes()
    with capacity_journal.journal(witness, readonly=True) as db, log.open("rb") as stream:
        state = capacity_journal.read(db)
        cut = live_cut.inspect(stream, state, 1)
        timed = check_values(records(original, offline), state, cut, time.time_ns()//1_000_000)
        row = stopped["owners"][0]
        check(all(row[k] == v for k, v in offline.items()) and row["retained"] == len(timed),
              "stopped scan differs from direct image replay")
    extra = {}
    controller = 0
    if replacement:
        images, options["transport"], extra["replacement"] = replace(root, images, root/"backup", original, offline)
        controller = 1
        extra["replacement"]["source_sha256"] = digest
        source = root/"restored"
        paths[controller].rename(source)
        original = source.read_bytes()
        digest = checksum(source)
    if replacement:
        check(offline["pages"] + len(timed) < REOPEN_AT, "replacement would trigger automatic cleanup")
    device = paths[controller]
    scans = {}
    for epoch, runtime in enumerate(("native", "seastar"), 1):
        shutil.copyfile(source, device)
        check(checksum(device) == digest, "changed image before restart")
        with target(root, images, epoch) as counters:
            if replacement and epoch == 1:
                restored = cut_start(out, witness, counters, "tcp", options["transport"], 1, 2048, replacement=True)
                check(restored == dict(stopped, read_ops=restored["read_ops"], read_bytes=restored["read_bytes"]),
                      "different interrupted values after restore")
            with serve(1, "--ring", "--ring-start-pct", "95", "--expiry-budget", "1", seastar=runtime == "seastar",
                       **options) as (proc, client):
                opening = client.info()
                receipt = json.loads(subprocess.check_output(
                    [sys.executable, "-B", TOOL, "verify-cut", *args], env=env, timeout=60))
                offline_live.compare_cut(stopped, receipt)
                check(receipt["checked"] == KEYS and not receipt["complete"] and
                      receipt["interrupted"]["complete_seconds"] >= window, "incomplete interrupted scan")
                closing = client.info()
                kill(proc)
            stats = counters()
        try:
            changes = check_expiry(original, device.read_bytes(), timed)
        except ValueError as error:
            # A live scan can start a cleanup pass. Preserve the evidence
            # even if every value matched but the expiry-only check failed.
            failure = dict(writer=writer, after_window=window, reader=runtime, offline=offline,
                           before=info(opening), after=info(closing), counters=stats, reason=str(error),
                           timed=len(timed), checked=receipt["checked"], image_sha256=digest,
                           observed_sha256=checksum(device), **extra)
            with (out/"failure.json").open("x") as file:
                print(json.dumps(failure, sort_keys=True), file=file)
            raise
        expired = len(timed)
        check(expired == offline["indexed"] - receipt["persistent"], "offline expiry mismatch")
        check(0 <= expired <= receipt["expired"] and closing["reactor_expired"] == expired
              and closing["keys"] == receipt["persistent"] and closing["checkpoints"] == 0
              and closing["pages_written"] == 2 * expired
              and closing["commit_generations"] == offline["generation"] + expired
              and stats["bytes_written"][controller] == sum(stats["bytes_written"]) == 8192 * expired
              and stats["bytes_read"][controller] > 0 and (checksum(device) == digest) == (expired == 0),
              "unexpected controller activity during recovery")
        scans[runtime] = dict(read_bytes=stats["bytes_read"][controller], written_bytes=stats["bytes_written"][controller],
                              before=info(opening), after=info(closing), **changes,
                              recovery_scan_ns=receipt.pop("recovery_scan_ns"))
        if epoch == 1:
            recovered = receipt
        else:
            check(receipt == recovered, "different recovered states across runtimes")
    return dict(writer=writer, after_window=window, before=before, written_bytes=written[0],
                image_sha256=digest, offline=offline, offline_counters=offline_stats,
                scans=scans, recovered=recovered, **extra)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("output", type=Path)
    cli.add_argument("--replacement", action="store_true", help="restore to a different blank namespace before scanning")
    cli.add_argument("--case", choices=("native-6", "seastar-6", "native-8", "seastar-8"),
                     help="run one fresh case in isolation")
    args = cli.parse_args()
    for window in (6, 8):
        for writer in ("native", "seastar"):
            label = f"{writer}-{window}"
            if args.case and label != args.case:
                continue
            out = args.output/label
            out.mkdir()
            with tempfile.TemporaryDirectory() as d:
                result = run(Path(d), out, writer, window, args.replacement)
            with (out/"verified.json").open("x") as file:
                print(json.dumps(result, sort_keys=True), file=file)
            cut = result["recovered"]["interrupted"]
            print(writer, window, cut["acknowledged_sets"], len(cut["pending"]), flush=True)
