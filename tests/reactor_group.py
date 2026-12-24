# SPDX-License-Identifier: BUSL-1.1
"""Real sockets and shared shard files across owner changes, crashes and upgrades."""
import concurrent.futures
import os
import subprocess
import sys
import tempfile
import time

from network import Client, encode, reply, serve


def key_hash(key):
    mask = 2**64 - 1
    h = 14695981039346656037
    for byte in key:
        h = (h ^ byte) * 1099511628211 & mask
    h = (h ^ (h >> 33)) * 0xff51afd7ed558ccd & mask
    h = (h ^ (h >> 33)) * 0xc4ceb9fe1a85ec53 & mask
    return h ^ (h >> 33)


def shard(key, n=2):
    return (key_hash(key) >> 48) % n


def info(c):
    return {k: int(v) for line in c("INFO").splitlines() if b":" in line
            for k, v in [line.split(b":", 1)] if v.isdigit()}


def exercise(path, adaptive=False, slots=False):
    keys = [next(bytes([i]) * 256 for i in range(256) if shard(bytes([i]) * 256) == s)
            for s in range(2)]
    values = [b"a\x00" * 4096, b"\x00b" * 4096]
    with serve(path, shards=2, reactor=True, password="guard", cache_mib=1,
               adaptive=adaptive, reply_slots=slots) as (port, p):
        c = Client(port)
        assert c("GET", keys[0]).startswith(b"-NOAUTH")
        assert c("PING").startswith(b"-NOAUTH")
        assert c("AUTH", "guard") == b"+OK"
        meta = info(c)
        assert meta[b"reactor"] == 1 and meta[b"shards"] == 2
        # Even an echo payload hashing to the other owner stays local.
        message = keys[1 - meta[b"reactor_owner"]]
        assert c("PING") == b"+PONG" and c("pInG", message) == message
        after = info(c)
        assert after[b"reactor_forwarded"] == meta[b"reactor_forwarded"] == 0
        if slots:
            assert after[b"reactor_0_reply_slots"] == after[b"reactor_1_reply_slots"] == 0
        assert meta[b"adaptive_wake"] == adaptive and meta[b"reply_slots"] == slots
        assert (b"reactor_0_pipe_signals" in meta) == adaptive
        if sys.platform == "linux":
            assert meta[b"reactor_0_cpu"] != meta[b"reactor_1_cpu"]
        assert c("MSET", keys[0], b"x", keys[1], b"y").startswith(b"-CROSSSLOT")
        assert c("MSETNX", keys[0], b"x", keys[1], b"y").startswith(b"-CROSSSLOT")
        # A value routed to another owner does not participate in this check.
        assert c("MSETNX", keys[1], keys[0]) == b":1"
        assert c("DEL", keys[1]) == b":1"
        assert c("DBSIZE") == b":0"
        assert c("TOWER.CHECKPOINT").startswith(b"-ERR")
        for key, value in zip(keys, values):
            assert c("SET", key, value) == b"+OK"
        assert c("DBSIZE") == b":2"
        assert c("MGET", *keys).startswith(b"-CROSSSLOT")
        assert c("TOWER.MGETPTTL", *keys).startswith(b"-CROSSSLOT")
        c.socket.sendall(b"".join(encode("GET", k) for _ in range(40) for k in keys))
        for _ in range(40):
            assert [reply(c.stream), reply(c.stream)] == values
        meta = info(c)
        assert meta[b"reactor_forwarded"] >= 41 and not meta[b"reactor_inbox_depth"]
        if slots:
            assert meta[b"reactor_0_reply_slots"] + meta[b"reactor_1_reply_slots"] == 1
        assert meta[b"reactor_0_keys"] == meta[b"reactor_1_keys"] == 1
        assert c("HELLO", 3)[b"proto"] == b":3"
        assert c("GET", b"missing") == b"_"
        c.close()
        p.kill()
        p.wait()
    # Acknowledged data must also open with the existing worker scheduler.
    with serve(path, shards=2) as (port, _):
        c = Client(port)
        assert [c("GET", key) for key in keys] == values
        c.close()

    with serve(path, shards=2, reactor=True, mode="periodic", flush_ms=5,
               adaptive=adaptive, rotate=adaptive, poll_us=250 if adaptive else 0, reply_slots=slots) as (port, _):
        def pipeline(i):
            client = Client(port)
            client.socket.sendall((encode("INCR", "ctr") + encode("GET", keys[i % 2])) * 100)
            result = []
            for _ in range(100):
                result.append(int(reply(client.stream)[1:]))
                assert reply(client.stream) == values[i % 2]
            client.close()
            return result
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            result = list(pool.map(pipeline, range(8)))
        assert sorted(x for group in result for x in group) == list(range(1, 801))
        c = Client(port)
        # Sample INFO while another connection mutates keys on both
        # owners. The aggregate and detail must use the same observations.
        def mutate():
            writer = Client(port)
            for i in range(120):
                key = b"temp:" + str(i).encode()
                assert writer("SET", key, b"value") == b"+OK"
                assert writer("DEL", key) == b":1"
            writer.close()
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            future = pool.submit(mutate)
            for _ in range(100):
                stats = info(c)
                for total, name in [(b"keys", b"keys"), (b"reactor_forwarded", b"forwarded"),
                                    (b"storage_refusals", b"storage_refusals"),
                                    (b"key_limit_refusals", b"key_limit_refusals")]:
                    assert stats[total] == stats[b"reactor_0_" + name] + stats[b"reactor_1_" + name]
            future.result()
        for key in keys:
            assert c("PEXPIRE", key, 100) == b":1"
        deadline = time.monotonic() + 5
        while c("DBSIZE") != b":1":
            assert time.monotonic() < deadline
            time.sleep(.025)
        assert c("GET", "ctr") == b"800"
        # Close during a pending cross-owner response. Socket reuse must
        # never deliver it to a new connection.
        for _ in range(32):
            client = Client(port)
            remote = 1 - info(client)[b"reactor_owner"]
            client.socket.sendall(encode("GET", keys[remote]))
            client.close()
            check = Client(port)
            assert check("PING") == b"+PONG"
            check.close()
        assert info(c)[b"rejected_commands"] == 0
        c.close()
    with serve(path, shards=2, reactor=True, mode="buffered") as (port, _):
        c = Client(port)
        assert c("GET", "ctr") == b"800"
        assert c("SET", keys[0], "saved") == b"+OK"
        assert c("SET", keys[1], "saved") == b"+OK"
        c.close()
    with serve(path, shards=2, reactor=True) as (port, _):
        c = Client(port)
        assert [c("GET", key) for key in keys] == [b"saved"] * 2
        c.close()


def routed_checkpoint(path):
    opts = dict(reactor=True, ring=True, shards=2, cache_mib=0)
    for extra in (["--shards", "1", "--ring"], ["--shards", "2"]):
        result = subprocess.run([sys.argv[1], "--reactor", "--file", path, "--durability", "durable",
                                 "--allow-shard-checkpoints", *extra],
                                capture_output=True, timeout=5)
        assert result.returncode and b"--allow-shard-checkpoints requires" in result.stderr
    hints = [next(b"\0"*255+bytes([i]) for i in range(256)
                  if shard(b"\0"*255+bytes([i])) == owner) for owner in range(2)]
    keys = [next(bytes([i]) for i in range(256) if shard(bytes([i])) == owner) for owner in range(2)]
    with serve(path, **opts) as (port, _):
        c = Client(port)
        assert not info(c)[b"allow_shard_checkpoints"]
        assert c("TOWER.CHECKPOINT", hints[0]).startswith(b"-ERR")
        for key in keys:
            for i in range(8):
                assert c("SET", key, bytes([i])*8192) == b"+OK"
        c.close()
    with serve(path, password="guard", shard_checkpoints=True, **opts) as (port, proc):
        c = Client(port)
        assert c("TOWER.CHECKPOINT", hints[0]).startswith(b"-NOAUTH")
        assert c("AUTH", "guard") == b"+OK"
        start = info(c)
        assert start[b"allow_shard_checkpoints"] == 1
        for args in [("TOWER.CHECKPOINT",), ("TOWER.COMMIT", hints[0]),
                     ("TOWER.CHECKPOINT", hints[0], hints[1]), ("TOWER.CHECKPOINT", b"x"*257)]:
            assert c(*args).startswith(b"-ERR")
        expected = [24, 24]
        local = start[b"reactor_owner"]
        for owner in (1-local, local):
            # Neither selector exists. Forwarding and local execution must
            # address exactly the same owner as the usual key routing rule.
            c.socket.sendall(encode("tower.checkpoint", hints[owner]) + encode("GET", keys[owner]))
            assert reply(c.stream) == b"+QUEUED" and reply(c.stream) == bytes([7])*8192
            expected[owner] = 3
            end = time.monotonic()+10
            while True:
                after = info(c)
                assert after[b"pages_written"] == after[b"reactor_0_pages_written"] + after[b"reactor_1_pages_written"]
                if [after[f"reactor_{i}_ring_data_pages".encode()] for i in range(2)] == expected and not any(
                        after[f"reactor_{i}_ring_cleanup_pending".encode()] for i in range(2)):
                    break
                assert time.monotonic() < end
                time.sleep(.005)
            for i, pages in enumerate(expected):
                prefix = f"reactor_{i}_".encode()
                assert after[prefix+b"ring_retired_pages"] == (24 if pages == 3 else 0)
                assert after[prefix+b"ring_relocated_pages"] == (3 if pages == 3 else 0)
            assert c("GET", hints[owner]) is None
        assert after[b"reactor_forwarded"] >= 2
        c.close()
        proc.kill()
        proc.wait()
    with serve(path, **opts) as (port, _):
        c = Client(port)
        assert c("DBSIZE") == b":2"
        for key in keys:
            assert c("GET", key) == bytes([7])*8192
        assert c("TOWER.CHECKPOINT", hints[1]).startswith(b"-ERR")
        c.close()


if __name__ == "__main__":
    if hasattr(os, "sched_getaffinity") and len(os.sched_getaffinity(0)) < 2:
        sys.exit(77)
    with tempfile.TemporaryDirectory() as root:
        routed_checkpoint(root + "/ring")
        exercise(root + "/group")
        exercise(root + "/adaptive", adaptive=True)
        exercise(root + "/slots", slots=True)
        exercise(root + "/adaptive-slots", adaptive=True, slots=True)
