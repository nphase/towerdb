# SPDX-License-Identifier: BUSL-1.1
"""Test cross-thread trace claims, ordered handoffs and end-to-end reconstruction."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from network import Client, free_port
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ci"))
from route_report import join, stages, STAGES
from stall_report import Request
from work_report import breakdown, verify


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("invalid handoff accepted")


def exercise():
    # The client completes at 190, before the kernel returns to the server.
    probe = Request(1, 0, "GET", 0, 4, 90, 110, 125, 130, 145, 0, 0, 148, 193)
    path = (0, 1, 112, 121, 152, 161)
    result = dict(zip(STAGES, stages(probe, path, 100, 2)))
    assert sum(result.values()) == 90 and result["send"] == 29 and result["client"] == 0
    assert result["blocked"] == result["pacing"] == result["post"] == 2
    assert result["return"] == result["inbox"] == 9
    for bad in [(0, 1, 112, 111, 152, 161), (0, 0, *path[2:]), (0, 1, 112, 121, 152, 191)]:
        reject(stages, probe, bad, 100, 2)
    if hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
        sys.exit(77)
    tower, latency = sys.argv[1:]
    env = dict(os.environ, TOWER_PASSWORD="confidential-route-test")
    with tempfile.TemporaryDirectory() as d:
        port = free_port()
        cmd = [tower, "--file", d + "/store", "--reactor", "--trace-owners", "--shards", "2",
               "--port", str(port), "--keys", "1024", "--pages", "4096"]
        invalid = [*cmd, "--trace-cpu"]
        invalid.remove("--trace-owners")
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--trace-cpu requires --trace-owners" in failed.stderr
        invalid[-1] = "--trace-work"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--trace-work requires --trace-owners" in failed.stderr
        for flag in ("--nvme-stats", "--nvme-poll-stats"):
            invalid[-1] = flag
            failed = subprocess.run(invalid, capture_output=True, timeout=5)
            assert failed.returncode and b"--nvme-stats requires a durable SPDK reactor" in failed.stderr
        invalid[-1] = "--compact-index"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--compact-index requires --ring" in failed.stderr
        invalid[-1] = "--dense-index"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--dense-index requires --ring" in failed.stderr
        invalid[-1] = "--word-index"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--word-index requires --ring" in failed.stderr
        failed = subprocess.run([*invalid, "--compact-index", "--ring"], capture_output=True, timeout=5)
        assert failed.returncode and b"select one index layout" in failed.stderr
        invalid[-1] = "--descriptor-fua"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"descriptor FUA requires" in failed.stderr
        invalid[-1] = "--async-appends"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--async-appends requires --async-checkpoint" in failed.stderr
        for option, required in (("--ttl-probes", "--async-probes"), ("--ttl-reclaim", "--async-reclaim")):
            invalid[-1] = option
            failed = subprocess.run(invalid, capture_output=True, timeout=5)
            assert failed.returncode and f"{option} requires {required}".encode() in failed.stderr
        invalid[-1] = "--async-ttl-sets"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--async-ttl-sets requires --async-probes or --async-reclaim" in failed.stderr
        invalid[-1] = "--async-probes"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"--async-probes requires --async-writes" in failed.stderr
        invalid[-1] = "--poll-gets-before-service"
        for extra in ([], ["--read-depth", "8"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--poll-gets-before-service requires SPDK" in failed.stderr
        invalid[-1] = "--sector-gets"
        for extra in ([], ["--read-depth", "8"], ["--read-depth", "8", "--cache-mib", "1"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--sector-gets requires SPDK" in failed.stderr
        invalid[-1] = "--async-mget"
        for extra in ([], ["--yield-reads", "--read-depth", "8"],
                      ["--overlap-reads", "--read-depth", "8"],
                      ["--work-budgets", "--overlap-reads", "--read-depth", "8"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--async-mget requires" in failed.stderr
        invalid[-1] = "--overwrite-cache-mib"
        for extra in ([], ["--ring"], ["--async-probes"]):
            failed = subprocess.run([*invalid, "1", *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--overwrite-cache-mib requires" in failed.stderr
        invalid[-1] = "--resume-gets"
        for policy in ("probes", "probe-scan"):
            failed = subprocess.run([*invalid, policy], capture_output=True, timeout=5)
            assert failed.returncode and f"--resume-gets {policy} requires --async-probes".encode() in failed.stderr
        invalid[-1] = "--publish-during-gets"
        for extra in ([], ["--ring", "--async-probes"], ["--ring", "--work-budgets"],
                      ["--async-probes", "--work-budgets"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--publish-during-gets requires" in failed.stderr
        invalid[-1] = "--reclaim-probes"
        for extra in ([], ["--work-budgets"], ["--work-budgets", "--async-probes"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--reclaim-probes requires" in failed.stderr
        invalid[-1] = "--early-probes"
        for extra in ([], ["--async-probes"], ["--work-budgets"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--early-probes requires" in failed.stderr
        invalid[-1] = "--group-probes"
        for extra in (["--group-sets", "4", "--read-depth", "8"],
                      ["--async-probes", "--read-depth", "8"],
                      ["--async-probes", "--group-sets", "4", "--read-depth", "2"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--group-probes requires" in failed.stderr
        invalid[-1] = "--defer-follower-probes"
        for extra in ([], ["--ring"], ["--group-probes"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--defer-follower-probes requires" in failed.stderr
        invalid[-1] = "--coalesce-mset"
        for extra in ([], ["--ring"], ["--async-writes"]):
            failed = subprocess.run([*invalid, *extra], capture_output=True, timeout=5)
            assert failed.returncode and b"--coalesce-mset requires" in failed.stderr
        invalid[-1] = "--trace-capacity"
        failed = subprocess.run(invalid, capture_output=True, timeout=5)
        assert failed.returncode and b"requires one reactor" in failed.stderr
        cmd.extend(["--trace-work", "--trace-capacity"])
        log = Path(d, "server")
        with log.open("w") as out:
            p = subprocess.Popen(cmd, env=env, stdout=out)
            try:
                for _ in range(500):
                    assert p.poll() is None
                    try:
                        peer = Client(port)
                        break
                    except ConnectionRefusedError:
                        time.sleep(.01)
                else:
                    raise RuntimeError("no listener")
                assert peer("TOWER.TRACE", 64).startswith(b"-NOAUTH")
                assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
                assert peer("TOWER.TRACE", 64) == b"+OK"
                peer.close()
                for _ in range(8):
                    peer = Client(port)
                    assert peer("AUTH", env["TOWER_PASSWORD"]) == b"+OK"
                    assert peer("TOWER.TRACE", 64).startswith(b"-ERR")
                    peer.close()
                base = [latency, "--trace-owners", "--auth", str(port), "4"]
                bad = subprocess.run([*base, "262145", "1"], env=env, capture_output=True)
                assert bad.returncode and b"262144" in bad.stderr
                data = subprocess.check_output([*base, "1024", "1", "64", "8192"],
                                               env=env, text=True, timeout=15)
            finally:
                p.terminate()
                assert p.wait(12) == 0
        server = log.read_text()
    assert all(x not in server + data for x in (env["TOWER_PASSWORD"], "bench:", "xxxx"))
    stats, result = join(data, server, 2, by_second=True)
    assert f"CPU_END {result['gaps']}\n" in server
    assert all(p["cpu_ns"] >= 0 for p in result["polling"])
    reject(join, data, server.replace("CPU_END ", "CPU_END 1 "), 2)
    work = breakdown(server, 2)
    verify(work, result["polling"])
    assert sum(o["calls"]["source_probe"] for o in work) >= stats["SET"]["samples"]
    for bad in (server.replace("WORK_END ", "LOST "), server.replace("WORK_FIELDS ", "LOST "),
                server.replace("WORK_TOTAL 0 ", "WORK_TOTAL 1 ")):
        reject(breakdown, bad, 2)
    assert result["paired"] == 1024 and all(s["count"] for s in result["groups"].values())
    assert sum(result["gets"]) == stats["GET"]["samples"]
    for op in ("GET", "SET"):
        sums = [g["sum_ns"] for k, g in result["groups"].items() if k.endswith(op.lower())]
        assert sum(sum(s.values()) for s in sums) == stats[op + "_SUM"]["elapsed_ns"]
    lines = [s for s in server.splitlines() if s.startswith("ROUTE ")]
    route = next(s for s in lines if s.split()[3] != s.split()[4])
    fields = route.split()
    for change in ("", route + "\n" + route, " ".join(fields[:5] + ["0"] * 4),
                   " ".join(fields[:4] + ["2"] + fields[5:])):
        reject(join, data, server.replace(route, change, 1), 2)
    for old, new in [("MAINT_END ", "LOST "), ("OWNERS 2", "OWNERS 3"),
                     ("TRACE_END 1024", "TRACE_END 1023")]:
        reject(join, data, server.replace(old, new), 2)
    reject(join, data.replace("LOOPBACK_START ", "LOST "), server, 2)


if __name__ == "__main__":
    exercise()
