# SPDX-License-Identifier: BUSL-1.1
"""One minute of encrypted traffic with clock bounds for a four-owner policy comparison."""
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
from cycle_report import early_probe_order, group_probe_order, independent_order, overwrite_order, probe_queue_order, validate
from durable_report import check
from tls import certificates


def capture_stopped(path, proc, owners):
    """Keep the last committed ring image from the private RAM target after client failure."""
    from runtime_trial import TRANSPORT
    if proc.poll() is None:
        proc.kill()
    proc.wait(15)
    prefix = path/"stopped"
    subprocess.run(["taskset", "-c", "2,4,6,8", "./towerctl", "export-tcp", TRANSPORT, str(owners),
                    prefix], check=True, timeout=90)
    for i in range(owners):
        image = f"{prefix}.{owners}.{i}"
        subprocess.run(["./towerctl", "verify", image, str(8192//owners)], check=True, timeout=45)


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


def trial(path):
    announced = path.name in (early_probe_order(True) + overwrite_order(True) +
                              probe_queue_order(True) + probe_queue_order())
    check(announced or path.name in overwrite_order() + group_probe_order() + independent_order() + early_probe_order(),
          "unexpected trial")
    os.sched_setaffinity(0, {9})
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        certificates(root)
        host = "127.0.0.1"
        cmd = ["taskset", "-c", "10,11", "./latency", "--churn-ms", "100", "--windows",
               "--poll-workers", "2", *(["--announce-start"] if announced else []),
               "--tls", host, root/"server-ca.crt", root/"client.crt",
               root/"client.key", "6502", "20", "16000", "60", "7820"]

        origins = path/"origins.jsonl" if os.environ.get("TOWER_QUEUE_ORIGINS") == "1" else None
        if origins:
            i = cmd.index("--poll-workers")
            cmd[i:i] = ["--queue-origins", origins]

        def drive(output, proc):
            samples, stop = [], Event()
            thread = Thread(target=clock_samples, args=(stop, samples))
            thread.start()
            try:
                result = measure(output, cmd, proc, capacity=True)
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

        row = run(path, drive, mtls=(host, root))
    row["sha256"] = {Path(f).name: hashlib.sha256(Path(f).read_bytes()).hexdigest()
                     for f in ("towerd", "latency", path/"client")}
    validate(row)
    if origins:
        from queue_origins import inspect_client
        queues = inspect_client(origins, (path/"client").read_bytes(), 20)
        check(queues["p99_ns"] == row["GET"]["p99_ns"], "queue p99 mismatch")
        print("queue", queues, flush=True)
    (path/"verified.json").write_text(json.dumps(row, separators=(",", ":"))+"\n")
    print("verified", path.name, row["GET"]["p99_ns"], row["CAPACITY"]["refused"],
          row["checked"], flush=True)


if __name__ == "__main__":
    trial(Path(sys.argv[1]))
