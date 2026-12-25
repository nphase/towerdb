# SPDX-License-Identifier: BUSL-1.1
"""Add paced encrypted arrays to the versioned four-owner schedule."""
import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import tempfile
import time

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from cycle_trial import run
from cycle_ledger import key, value
from cycle_report import array_sector_order, matched_mget_order, paired_mget_order, validate
from durable_report import check
from mget_report import check_array_ranges, groups, PERIOD, SAMPLES
from spdk_group import env, ticks
from tls import certificates


def drive(output, proc, root, watch, client_trace=False):
    def cpu():
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        return round((usage.ru_utime + usage.ru_stime)*1e9)

    paired = output.name in paired_mget_order() + array_sector_order()
    arrays = groups(paired)
    keys = [[key(i) for i in ids] for ids in arrays]
    expected = [[value(i, 0) for i in ids] for ids in arrays]
    if paired:
        expected = [[part for v in row for part in (v, -1)] for row in expected]
    command = "TOWER.MGETPTTL" if paired else "MGET"
    host = "127.0.0.1"
    trace = ["--trace-client"] if watch or client_trace else []
    cmd = ["taskset", "-c", "10,11", "./latency", *trace, "--churn-ms", "100", "--windows",
           "--poll-workers", "2", "--announce-start", "--tls", host, root/"server-ca.crt",
           root/"client.crt", root/"client.key", "6502", "20", "16000", "12", "7820"]
    stamps, call_cpu = [], []
    with redis.Redis(host=host, port=6502, password=env["TOWER_PASSWORD"],
                     socket_timeout=5, retry=Retry(NoBackoff(), 0), ssl=True,
                     ssl_check_hostname=True, ssl_ca_certs=str(root/"server-ca.crt"),
                     ssl_certfile=str(root/"client.crt"), ssl_keyfile=str(root/"client.key")) as client:
        check(client.ping(), "array connection")
        socket_owner = client.info()["reactor_owner"]
        before, server, cpu_start = time.monotonic_ns(), ticks(proc), cpu()
        # A regular file lets the benchmark drain its output even when
        # the MGET connection is waiting for its own last response.
        with (output/"original").open("xb") as log, subprocess.Popen(cmd, env=env, stdout=log) as child:
            try:
                while True:
                    lines = (output/"original").read_bytes().splitlines(keepends=True)
                    if len(lines) >= 2 and lines[1].endswith(b"\n"):
                        break
                    check(child.poll() is None and time.monotonic_ns() - before < 45*10**9,
                          "missing client origin")
                    time.sleep(.005)
                marker, stamp = lines[1].split()
                origin = int(stamp)
                check(lines[0].startswith(b"keys=") and marker == b"SCHEDULE_NS" and
                      before < time.monotonic_ns() < origin, "late schedule handoff")
                cpu_begin = time.thread_time_ns()
                for j in range(SAMPLES):
                    due = origin + j*PERIOD
                    delay = due - time.monotonic_ns()
                    if delay > 0:
                        time.sleep(delay / 1e9)
                    check(child.poll() in (None, 0, 3), "load failed during MGET")
                    owner = j % 4
                    if watch:
                        begin = time.thread_time_ns()
                    sent = time.monotonic_ns()
                    check(client.execute_command(command, *keys[owner]) == expected[owner],
                          "array bytes, expiry or order")
                    stamps.append((sent-due, time.monotonic_ns()-due))
                    if watch:
                        call_cpu.append(time.thread_time_ns()-begin)
                cpu_end = time.thread_time_ns()
                code = child.wait(60)
                check(code in (0, 3), "load failed")
            finally:
                if child.poll() is None:
                    child.kill()
    elapsed, used = time.monotonic_ns()-before, ticks(proc)-server
    plan, _, results = (output/"original").read_bytes().split(b"\n", 2)
    extra = {}
    if watch:
        from target_watch import mark_origin
        mark_origin(origin)
        extra = dict(_origin=origin, call_cpu=call_cpu)
    if watch or client_trace:
        marker, results = results.split(b"\n", 1)
        check(marker == f"LOOPBACK_START {origin}".encode(), "inconsistent client clock")
        lines = results.splitlines(keepends=True)
        (output/"requests").write_bytes(b"".join(line for line in lines if line.startswith(b"CLIENT ")))
        results = b"".join(line for line in lines if not line.startswith(b"CLIENT "))
    (output/"client").write_bytes(plan+b"\n"+results)
    (output/"arrays").write_text(json.dumps(stamps)+"\n")
    return dict(case=output.name, elapsed_ns=elapsed, ticks=used, hz=os.sysconf("SC_CLK_TCK"),
                client_cpu_ns=cpu()-cpu_start, status=code,
                arrays=dict(cpu=3, ids=arrays, cpu_ns=cpu_end-cpu_begin, times=stamps,
                            socket_owner=socket_owner), **extra)


if __name__ == "__main__":
    path = Path(sys.argv[1])
    check(path.name in matched_mget_order() + paired_mget_order() + array_sector_order(), "unexpected trial")
    client_trace = sys.argv[2:]==["--trace-client"] and path.name in paired_mget_order()
    check(client_trace or len(sys.argv)==2,"unexpected trace option")
    watch = "arraywatch-" in path.name
    os.sched_setaffinity(0, {3})
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        certificates(root)
        row = run(path, lambda out, p: drive(out, p, root, watch, client_trace),
                  mtls=("127.0.0.1", root), capture=watch)
    row["sha256"] = {Path(f).name: hashlib.sha256(Path(f).read_bytes()).hexdigest()
                     for f in ("towerd", "latency", path/"client", path/"arrays")}
    destination = "before-target-stop" if watch else "verified"
    if client_trace:
        destination = "verified-trace"
        row["requests_sha256"] = hashlib.sha256((path/"requests").read_bytes()).hexdigest()
    validate(row)
    if path.name in array_sector_order():
        check_array_ranges(row)
    (path/destination).write_text(json.dumps(row, separators=(",", ":"))+"\n")
    print("verified", path.name, row["GET"]["p99_ns"], row["checked"], flush=True)
