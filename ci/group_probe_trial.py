# SPDX-License-Identifier: BUSL-1.1
"""One minute of encrypted traffic with clock bounds for a four-owner policy comparison."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time

from clock_bounds import bounds
from cycle_trial import measure, run
from cycle_report import early_probe_order, group_probe_order, independent_order, overwrite_order, probe_queue_order, publish_order, validate
from durable_report import check
from tls import certificates


def capture_stopped(path, proc, owners):
    """Keep the last committed ring image from the private RAM target after client failure."""
    from runtime_trial import TRANSPORT
    if proc.poll() is None:
        proc.kill()
    proc.wait(15)
    stopped = time.time_ns()//1_000_000
    prefix = path/"stopped"
    subprocess.run(["taskset", "-c", "2,4,6,8", "./towerctl", "export-tcp", TRANSPORT, str(owners),
                    prefix], check=True, timeout=90)
    for i in range(owners):
        image = f"{prefix}.{owners}.{i}"
        subprocess.run(["./towerctl", "verify", image, str(8192//owners)], check=True, timeout=45)
    with (path/"stopped.json").open("x") as out:
        json.dump(dict(owners=owners, stopped_ms=stopped, status=proc.returncode), out)


def clock_samples(stop, samples):
    # Bound the realtime-minus-monotonic offset even if the VM deschedules
    # us between the reads. Only compare clocks within this one Linux guest.
    while True:
        before = time.monotonic_ns()
        wall = time.time_ns()
        after = time.monotonic_ns()
        samples.append((before, wall, after))
        if stop.wait(.005):
            return


@contextmanager
def expiry_recording(path, enabled):
    if not enabled:
        yield None
        return
    from owner_watch import sealed_recording
    size = 25 * 8 * 960000
    with sealed_recording(size) as fd:
        try:
            yield fd
        finally:
            # run() reaps the server before leaving its serve() context.
            # Preserve complete rows even when the client's ledger is absent.
            with (path/"expiry.bin").open("xb") as out:
                for pos in range(0, size, 1 << 20):
                    chunk = os.pread(fd, min(size-pos, 1 << 20), pos)
                    check(len(chunk) == min(size-pos, 1 << 20), "short expiry trace")
                    out.write(chunk)


def trial(path, *, interrupt=False):
    announced = path.name in (early_probe_order(True) + overwrite_order(True) +
                              probe_queue_order(True) + probe_queue_order() + publish_order(True) + publish_order())
    check(announced or path.name in overwrite_order() + group_probe_order() + independent_order() + early_probe_order(),
          "unexpected trial")
    watch = os.environ.get("TOWER_EXPIRY_WATCH") == "1"
    if interrupt:
        check(watch and path.name == probe_queue_order(True)[0], "unexpected interruption")
    if watch:
        check(path.name in probe_queue_order(True) + group_probe_order(), "wrong expiry schedule")
        announced = True
    os.sched_setaffinity(0, {9})
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        certificates(root)
        host = "127.0.0.1"
        cmd = ["taskset", "-c", "10,11", "./latency", "--churn-ms", "100", "--windows",
               "--poll-workers", "2", *(["--announce-start"] if announced else []),
               "--tls", host, root/"server-ca.crt", root/"client.crt",
               root/"client.key", "6502", "20", "16000", "60", "7820"]

        if watch:
            cmd[3:4] = ["./latency_scratch", "--trace-requests"]
        origins = path/"origins.jsonl" if os.environ.get("TOWER_QUEUE_ORIGINS") == "1" else None
        if origins:
            i = cmd.index("--poll-workers")
            cmd[i:i] = ["--queue-origins", origins]

        def drive(output, proc):
            samples, stop = [], Event()
            thread = Thread(target=clock_samples, args=(stop, samples))
            thread.start()
            try:
                result = measure(output, cmd, proc, capacity=True, timeout=35 if interrupt else 90)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                stop.set()
                try:
                    capture_stopped(path, proc, 4)
                except (OSError, subprocess.SubprocessError) as error:
                    print("Could not preserve interrupted image", error, file=sys.stderr, flush=True)
                raise
            finally:
                stop.set()
                thread.join()
                (path/"clocks").write_text(json.dumps(samples)+"\n")
                summary = bounds(samples)
                print("clock", path.name, summary, flush=True)
            result["clocks"] = summary
            return result

        with expiry_recording(path, watch) as fd:
            row = run(path, drive, mtls=(host, root), expiry_fd=fd)
    files = ("towerd_expiry", "latency_scratch", path/"expiry.bin", path/"clocks") if watch else ("towerd", "latency")
    row["sha256"] = {Path(f).name: hashlib.sha256(Path(f).read_bytes()).hexdigest()
                     for f in (*files, path/"client")}
    validate(row)
    if origins:
        from queue_origins import inspect_client
        queues = inspect_client(origins, (path/"client").read_bytes(), 20)
        check(queues["p99_ns"] == row["GET"]["p99_ns"], "queue p99 mismatch")
        print("queue", queues, flush=True)
    receipt = "expiry-verified.json" if watch else "verified.json"
    (path/receipt).write_text(json.dumps(row, separators=(",", ":"))+"\n")
    print("verified", path.name, row["GET"]["p99_ns"], row["CAPACITY"]["refused"],
          row["checked"], flush=True)


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if sys.argv[2:] == ["--interrupt"]:
        try:
            trial(path, interrupt=True)
        except subprocess.TimeoutExpired as failure:
            # TimeoutExpired can carry the remaining wait after spawning.
            check("./latency_scratch" in failure.cmd and
                  (path/"stopped.json").is_file() and (path/"expiry.bin").is_file(),
                  "client interruption without verified capture")
            print("Interrupted client, retained decision trace and verified images", flush=True)
        else:
            raise RuntimeError("expected client timeout")
    else:
        check(len(sys.argv) == 2, "unexpected arguments")
        trial(path)
