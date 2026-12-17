# SPDX-License-Identifier: BUSL-1.1
"""Isolate socket progress during eight 50 ms expiry reads on a disposable SPDK target."""
from contextlib import closing
from pathlib import Path
import json
import os
import signal
import sys
import time

from expiry_churn import key, sleep_until, value
from spdk_group import connect, serve


def run(directory):
    _, runtime, policy, _ = directory.name.split("-")
    assert runtime in ("native", "seastar") and policy in ("io", "wait")
    overlap = policy == "io"
    options = ["--ring", "--async-reclaim", "--expiry-budget", "8", "--work-budgets"]
    if overlap:
        options.append("--async-expiry")
    # Keep every position in one region. Each 8 KiB value uses a separate
    # sealed extent. The delay target holds reads only, leaving writes alone.
    os.sched_setaffinity(0, {9})
    with serve(1, "--initialize", *options, limit=32, seastar=runtime == "seastar") as (p, client), \
            closing(connect()) as probe:
        start = client.info()
        assert start["async_expiry"] == int(overlap) and start["expiry_budget"] == 8
        assert not start["cache_mib"] and start["durability"] == "durable"
        assert client.set(key(8), value(8))
        target = time.monotonic_ns() + 1_000_000_000
        latest = target
        for i in range(8):
            ttl = (target - time.monotonic_ns() + 999999) // 10**6
            assert ttl > 0 and client.set(key(i), value(i), px=ttl)
            latest = max(latest, time.monotonic_ns() + ttl * 10**6)
        assert client.dbsize() == 9 and time.monotonic_ns() < target
        sleep_until(max(target + 20_000_000, latest + 2_000_000))
        sent = time.monotonic_ns()
        assert probe("GET", "absent") is None
        miss = time.monotonic_ns()
        assert probe("GET", key(8)) == value(8)
        hit = time.monotonic_ns()
        end = client.info()
        while end["keys"] != 1:
            assert time.monotonic_ns() < target + 4_000_000_000
            time.sleep(.002)
            end = client.info()
        assert end["reactor_expired"] == 8 and not end["storage_refusals"]
        assert not end["checkpoints"] and not end["rejected_commands"]
        row = dict(case=directory.name, latest_ns=latest-target, sent_ns=sent-target,
                   miss_ns=miss-sent, hit_ns=hit-miss, expired=end["reactor_expired"],
                   async_expiry=end["async_expiry"], pages_read=end["pages_read"]-start["pages_read"],
                   reads=end.get("reactor_expiry_reads", 0), commits=end.get("reactor_expiry_commits", 0),
                   concurrent=end.get("reactor_gets_during_expiry_reads", 0))
        assert client.set(key(0), b"replacement")
        p.kill()
        assert p.wait(12) == -signal.SIGKILL
    with serve(1, "--ring", limit=32) as (_, client):
        assert client.dbsize() == 2
        assert client.mget([key(i) for i in range(9)]) == [b"replacement", *([None]*7), value(8)]
    row["checked"] = 9
    print(json.dumps(row), flush=True)
    (directory / "result").write_text(json.dumps(row) + "\n")


if __name__ == "__main__":
    run(Path(sys.argv[1]))
