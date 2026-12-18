# SPDX-License-Identifier: BUSL-1.1
"""Exercise GET timing, pipelining, periodic deadlines and cached reads."""
import subprocess
import sys
import tempfile
import time
from network import Client, encode, reply, serve


def fields(client):
    return {k.decode(): int(v) for k, _, v in
            (line.partition(b":") for line in client("INFO").splitlines()) if v.isdigit()}


def totals(info, count):
    assert info["get_samples"] == count
    assert 0 <= info["get_storage_over_budget"] <= info["get_slow_count"] <= count
    for suffix in ("sum_ns", "slow_sum_ns"):
        assert info["get_total_" + suffix] == sum(
            info[f"get_{stage}_{suffix}"] for stage in
            ("queue", "storage", "execution", "batch", "pickup")), info


with tempfile.TemporaryDirectory() as d:
    reactor = "--reactor" in sys.argv
    for cached in (0, 1):
        for poll in (0, 500):
            path = f"{d}/{cached}-{poll}"
            with serve(path, profile=True, poll_us=poll, cache_mib=cached, reactor=reactor, overlap=not reactor) as (port, _):
                c = Client(port)
                info = fields(c)
                totals(info, 0)
                assert info["poll_us"] == poll and info["profile_get"] == 1
                value = bytes(range(256)) * 32
                assert c("SET", "k", value) == b"+OK"
                assert c("GET", "absent") is None
                totals(fields(c), 1)
                assert fields(c)["get_storage_sum_ns"] == 0
                assert c("MGET", "k", "absent") == [value, None]
                assert c("GET").startswith(b"-ERR")
                c.socket.sendall(encode("get", "k") * 40)
                for _ in range(40):
                    assert reply(c.stream) == value
                info = fields(c)
                totals(info, 41)
                assert info["reactor"] == reactor and info["read_depth"] == 1
                assert info["async_gets"] == info["async_read_peak"] == 0
                assert ("reactor_active_count" in info) == reactor
                if reactor:
                    assert info["reactor_active_count"] > 0
                    assert info["reactor_command_count"] >= 2
                    for stage in ("active", "slot", "drain", "maintenance", "command"):
                        prefix = f"reactor_{stage}_"
                        count = info[prefix + "count"]
                        for threshold in (25, 50, 100, 250):
                            number = info[prefix + f"ge{threshold}us"]
                            assert number <= count
                            assert bool(number) == (info[prefix + "max_ns"] >= threshold * 1000)
                            count = number
                    assert info["get_batch_sum_ns"] == info["get_pickup_sum_ns"] == 0
                assert (info["get_storage_sum_ns"] == 0) == bool(cached)
                assert info["get_total_p99_ns"] >= info["get_total_p50_ns"] > 0
                c.close()
    with serve(d + "/periodic", mode="periodic", flush_ms=2, poll_us=10000, reactor=reactor) as (port, _):
        c = Client(port)
        assert c("SET", "k", "v") == b"+OK"
        limit = time.monotonic() + 5
        while fields(c)["commit_generations"] < 2:
            assert time.monotonic() < limit
            assert c("GET", "k") == b"v"
        info = fields(c)
        assert info["profile_get"] == 0 and "get_samples" not in info
        assert "reactor_active_count" not in info
        c.close()
    p = subprocess.run([sys.argv[1], "--file", d + "/invalid", "--poll-us", "10001"],
                       capture_output=True, timeout=5)
    assert p.returncode and b"invalid numeric option" in p.stderr

    for opts in (["--async-writes"], ["--shards", "2", "--profile-get"],
                 ["--shards", "2", "--trace-requests"], ["--trace-owners"], ["--rotate-accept"],
                 ["--adaptive-wake"], ["--pace-groups"], ["--resume-gets", "bad"],
                 ["--request-watch-fd", "3"], ["--resume-gets", "maintenance"],
                 ["--resume-gets", "independent"], ["--resume-gets", "clean"], ["--resume-gets", "commit"], ["--resume-gets", "queued"],
                 ["--yield-reads"], ["--work-budgets"], ["--async-checkpoint"],
                 ["--defer-mirrors"], ["--skip-empty"],
                 ["--overlap-reads"], ["--read-depth", "8"],
                 ["--read-depth", "0"], ["--read-depth", "33"]):
        p = subprocess.run([sys.argv[1], "--file", d + "/invalid", "--reactor", *opts],
                           capture_output=True, timeout=5)
        assert p.returncode == 1 and p.stderr
