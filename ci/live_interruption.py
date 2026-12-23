# SPDX-License-Identifier: BUSL-1.1
"""Interrupt live TLS traffic on one disposable SPDK namespace. Reopen with both runtimes."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from interrupted_image import check_expiry, check_values, records
from cleaning_seed import checksum, flags
from durable_report import check
from network_trial import ROOT, process, wait_port
from resume_capacity import HOST, LOADER, TRANSPORT, certificates, env, kill, serve, target
import capacity_journal
import live_cut


KEYS = 1000
FIRST = 100_000_000_000 - KEYS
PAGES = 4096
RATE = 1600
TOOL = LOADER.with_name("live_churn.py")


def interrupt(proc, client, args, log, window):
    cmd = ["taskset", "-c", "10,11,12", sys.executable, "-B", TOOL, "run", *args,
           "--latency", "./latency", "--rate", str(RATE), "--seconds", "12",
           "--ttl-ms", "100" if window == 8 else "0", "--pin-workers", "--prepare-values"]
    cmd += ["--read-seconds", "2"] if window == 8 else ["--sockets", "60"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env) as runner:
        try:
            end = time.monotonic() + 90
            while runner.poll() is None and time.monotonic() < end:
                if log.exists() and f"WINDOW second={window} ".encode() in log.read_bytes():
                    break
                time.sleep(.005)
            before = client.info()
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
    return {k: before[k] for k in ("storage_refusals", "checkpoints", "cache_mib", "commit_generations")}


def info(row):
    return {k: row[k] for k in ("keys", "checkpoint_active_pages", "pages_written", "checkpoints",
                               "commit_generations", "reactor_expired", "pages_read")}


def run(root, out, writer, window):
    certificates(root)
    # Both single-owner servers use the same authenticated loopback backend.
    # Seastar does not have the native TLS listener.
    settings = dict(os.environ, TOWER_TLS_LISTEN=HOST + ":6502", TOWER_LOCAL_PORT="6380",
                    TOWER_SERVER_PEM=str(root/"server.pem"), TOWER_CLIENT_CA=str(root/"client-ca.crt"))
    with process(["taskset", "-c", "3", "haproxy", "-db", "-f", ROOT/"deploy/haproxy.cfg"],
                 proxy=True, env=settings, stdout=sys.stderr) as proxy:
        wait_port(HOST, 6502, 10, proxy)
        return compare(root, out, writer, window)


def compare(root, out, writer, window):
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
            before = interrupt(proc, client, args, log, window)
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
    scans = {}
    for epoch, runtime in enumerate(("native", "seastar"), 1):
        shutil.copyfile(source, paths[0])
        check(checksum(paths[0]) == digest, "changed image before restart")
        with target(root, images, epoch) as counters:
            with serve(1, "--ring", "--ring-start-pct", "95", "--expiry-budget", "1", seastar=runtime == "seastar",
                       **options) as (proc, client):
                opening = client.info()
                receipt = json.loads(subprocess.check_output(
                    [sys.executable, "-B", TOOL, "verify-cut", *args], env=env, timeout=60))
                check(receipt["checked"] == KEYS and not receipt["complete"] and
                      receipt["interrupted"]["complete_seconds"] >= window, "incomplete interrupted scan")
                closing = client.info()
                kill(proc)
            stats = counters()
        changes = check_expiry(original, paths[0].read_bytes(), timed)
        expired = len(timed)
        check(expired == offline["indexed"] - receipt["persistent"], "offline expiry mismatch")
        check(0 <= expired <= receipt["expired"] and closing["reactor_expired"] == expired
              and closing["keys"] == receipt["persistent"] and closing["checkpoints"] == 0
              and closing["pages_written"] == 2 * expired
              and closing["commit_generations"] == offline["generation"] + expired
              and stats["bytes_written"] == [8192 * expired, 0, 0, 0] and stats["bytes_read"][0] > 0
              and (checksum(paths[0]) == digest) == (expired == 0),
              "unexpected controller activity during recovery")
        scans[runtime] = dict(read_bytes=stats["bytes_read"][0], written_bytes=stats["bytes_written"][0],
                              before=info(opening), after=info(closing), **changes,
                              recovery_scan_ns=receipt.pop("recovery_scan_ns"))
        if epoch == 1:
            recovered = receipt
        else:
            check(receipt == recovered, "different recovered states across runtimes")
    return dict(writer=writer, after_window=window, before=before, written_bytes=written[0],
                image_sha256=digest, offline=offline, offline_counters=offline_stats,
                scans=scans, recovered=recovered)


if __name__ == "__main__":
    output = Path(sys.argv[1])
    for window in (6, 8):
        for writer in ("native", "seastar"):
            out = output/f"{writer}-{window}"
            out.mkdir()
            with tempfile.TemporaryDirectory() as d:
                result = run(Path(d), out, writer, window)
            with (out/"verified.json").open("x") as file:
                print(json.dumps(result, sort_keys=True), file=file)
            cut = result["recovered"]["interrupted"]
            print(writer, window, cut["acknowledged_sets"], len(cut["pending"]), flush=True)
