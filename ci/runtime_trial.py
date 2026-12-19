# SPDX-License-Identifier: BUSL-1.1
"""One authenticated, isolated single-owner runtime comparison on stall.sh's RAM target."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import time

import redis

from network_trial import process, ticks, wait_port
from durable_report import check

TRANSPORT = "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4420 subnqn:nqn.2025-01.io.towerdb:stall"
FIELDS = ("durability", "shards", "reactor", "keys", "profile_get", "poll_us", "cache_mib",
          "cache_page_hits", "cache_page_misses", "pages_read", "pages_written", "read_depth",
          "overlap_reads", "async_writes", "async_gets", "async_commits", "group_sets", "yield_reads",
          "rejected_commands", "reactor_queue_depth", "reactor_queue_peak", "async_read_peak",
          "commit_generations", "checkpoints")


def check_signal_masks(pid):
    mask = sum(1 << (sig - 1) for sig in (signal.SIGINT, signal.SIGTERM))
    helpers = 0
    for task in Path(f"/proc/{pid}/task").iterdir():
        try:
            status = (task / "status").read_text().splitlines()
        except FileNotFoundError:
            continue
        blocked = int(next(s.split()[1] for s in status if s.startswith("SigBlk:")), 16)
        # Seastar may temporarily block all signals on entry to epoll.
        if int(task.name) != pid:
            check(blocked & mask == mask, "unmasked shutdown signal on helper " + status[0])
            helpers += 1
    check(helpers > 0, "missing SPDK helpers")


@contextmanager
def serve(engine, env, initialize, options=(), *, stdout=None, killed=False):
    exe = "./towerd_seastar" if engine == "seastar" else "./towerd"
    cmd = ["taskset", "-c", "0-3", exe, "--reactor", "--nvme-tcp", TRANSPORT, "--keys", "8192",
           "--read-depth", "8", "--cache-mib", "4", "--durability", "durable",
           "--overlap-reads", "--async-writes", *options]
    if initialize:
        cmd.append("--initialize")
    with process(cmd, env=env, stdout=stdout, killed=killed) as db:
        wait_port("127.0.0.1", 6380, 60, db)
        with redis.Redis(host="127.0.0.1", port=6380, password=env["TOWER_PASSWORD"],
                         socket_timeout=30) as client:
            info = client.info()
            check(info.get("seastar", 0) == int(engine == "seastar"), "wrong runtime")
            check(os.sched_getaffinity(db.pid) == {0}, "server CPU")
            if engine == "seastar":
                check_signal_masks(db.pid)
            yield db, client


def verify(client, count):
    check(client.dbsize() == count, "recovered key count")
    for start in range(0, count, 64):
        ids = range(start, min(start + 64, count))
        values = client.mget([f"bench:{k}" for k in ids])
        check(values == [k.to_bytes(8, "little") + b"x" * 8184 for k in ids], "recovery mismatch")


def run(output):
    kind, mix, choice, _ = output.name.split("-")
    schedule = kind == "schedule"
    engine = "native" if schedule else choice
    options = ()
    if schedule:
        options = {"inline": (), "yield": ("--yield-reads",), "budget": ("--work-budgets",)}[choice]
    env = dict(os.environ, TOWER_PASSWORD=secrets.token_hex(24))
    keys = {"ping": 0, "cache": 128, "smoke": 128}.get(mix, 4096)
    rate, seconds = {"overload": (32000, 4), "skewed": (32000, 4),
                     "smoke": (1000, 1)}.get(mix, (4500, 8))
    cmd = ["taskset", "-c", "6-7", "./latency"]
    if mix in ("ping", "cache"):
        cmd += ["--probe", "ping" if mix == "ping" else "get"]
    cmd += ["--auth", "6380", "16", str(rate), str(seconds)]
    if keys:
        cmd += [str(keys), "8192"]
    if mix in ("hot", "skewed"):
        cmd += ["128", "90"]
    with serve(engine, env, True, options) as (db, client):
        base = client.info()
        check(base["keys"] == 0, "expected fresh namespace")
        if schedule:
            for i in range(16):
                check(client.set(f"ttl:{i}", "temporary", px=2000), "sentinel SET")
            base = client.info()
            check(base["keys"] == 16 and base["reactor_expired"] == 0, "sentinel population")
        t0, begin = ticks(db), time.monotonic_ns()
        data = subprocess.check_output(cmd, env=env, text=True, timeout=100)
        duration = time.monotonic_ns() - begin
        cpu = ticks(db) - t0
        check(os.sched_getaffinity(db.pid) == {0}, "server moved")
        status = Path(f"/proc/{db.pid}/status").read_text().splitlines()
        peak = int(next(s.split()[1] for s in status if s.startswith("VmHWM:")))
        info = client.info()
        fields = {k: info[k] for k in FIELDS}
        for k in ("commit_generations", "pages_written", "pages_read", "cache_page_hits", "cache_page_misses"):
            fields[k] -= base[k]
        if schedule:
            for k in ("reactor_expired", "work_budgets", "reactor_read_budget_stops",
                      "reactor_group_budget_stops", "reactor_read_yields", "async_read_full"):
                fields[k] = info[k]
            fields["async_commits"] -= base["async_commits"]
            check(fields["reactor_expired"] == 16, "sentinel expiry stalled")
        print(data, flush=True)
        check(info["keys"] == keys and not info["rejected_commands"], "server totals")
    other = "native" if schedule or engine == "seastar" else "seastar"
    with serve(other, env, False) as (_, client):
        verify(client, keys)
    row = dict(case=output.name, engine=engine, reopened_by=other, checked=keys,
               ticks=cpu, hz=os.sysconf("SC_CLK_TCK"), elapsed_ns=duration, peak_kib=peak, info=fields)
    for line in data.splitlines():
        key, *items = line.split()
        if "=" in key:
            items.insert(0, key)
            key = "plan"
        check(key not in row, "duplicate client record")
        row[key] = {k: int(v) for k, v in (f.split("=") for f in items)}
    (output / "result").write_text(json.dumps(row, separators=(",", ":")) + "\n")
    print(output.name, "recovered", keys, "keys with", other, flush=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]))
