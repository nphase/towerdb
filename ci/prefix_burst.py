# SPDX-License-Identifier: BUSL-1.1
"""Versioned burst on one owner, with the same live prefix as the hot shard."""
from contextlib import closing, ExitStack
import json
import os
from pathlib import Path
import signal
import sys

from allocator_trial import OPTIONS
from durable_report import check
from network import encode, reply
from spdk_group import connect, refused, serve
from wide_trial import key

COUNT, LANES, ROUNDS = 1149, 16, 20
FIELDS = ("durability", "ring", "keys", "cache_mib", "async_reclaim", "group_sets", "pace_groups",
          "scale_reclaim", "ring_start_pct", "ring_limit_hits", "ring_early_slices", "ring_extra_slices",
          "ring_scaled_slices", "ring_paced_groups", "ring_async_commits", "ring_async_extents",
          "storage_refusals", "key_limit_refusals", "rejected_commands", "joined_sets", "async_commits",
          "logical_bytes", "pages_written", "checkpoints", "commit_generations", "ring_wraps",
          "ring_relocated_pages", "reactor_queue_peak", "async_expiry", "expiry_budget")


def value(lane, version):
    return lane.to_bytes(8, "little") + bytes([version]) * 8184


def run(path):
    _, _, runtime, policy, rep = path.name.split("-")
    check(runtime in ("native", "seastar") and policy in ("fixed", "scaled") and rep in ("1", "2"),
          "unexpected case")
    if runtime == "native" and policy == "fixed" and rep == "1":
        refused(1, b"--scale-reclaim requires", "--scale-reclaim")
        refused(1, b"--scale-reclaim requires", "--ring", "--async-reclaim",
                "--group-sets", "8", "--scale-reclaim")
    options = OPTIONS[OPTIONS.index("--ring"):]
    if policy == "scaled":
        options.append("--scale-reclaim")
    versions = [0] * COUNT
    errors = []
    with serve(1, "--initialize", *options, limit=2048, seastar=runtime == "seastar") as (p, client), \
            ExitStack() as stack:
        # Wait after each initial write to fix the on-device order.
        for i in range(COUNT):
            check(client.set(key(i), value(i, 0)), "initial SET")
        before = client.info()
        check(before["async_commits"] == COUNT and before["keys"] == COUNT and
              not before["checkpoints"] and before["checkpoint_bank_pages"] == 4094 and
              before["checkpoint_active_pages"] == 3 * COUNT, "preload")
        peers = [stack.enter_context(closing(connect())) for _ in range(LANES)]
        packets = [b"".join(encode("SET", key(i), value(i, v)) for v in range(1, ROUNDS+1)) +
                   encode("GET", key(i)) for i in range(LANES)]
        # Queue all lanes before resuming the owner. This is a pressure
        # test, so no client timings from the pause enter the latency data.
        p.send_signal(signal.SIGSTOP)
        try:
            check(os.WIFSTOPPED(os.waitpid(p.pid, os.WUNTRACED)[1]), "pause")
            for c, packet in zip(peers, packets):
                c.socket.sendall(packet)
        finally:
            p.send_signal(signal.SIGCONT)
        for i, peer in enumerate(peers):
            for v in range(1, ROUNDS+1):
                status = reply(peer.stream)
                if status == b"+OK":
                    versions[i] = v
                else:
                    check(status == b"-OOM storage capacity reached", "unexpected SET reply")
                    errors.append([i, v])
            check(reply(peer.stream) == value(i, versions[i]), "wrong dependent GET")
        m = client.info()
        check(m["storage_refusals"] == len(errors), "unaccounted storage rejection")
        row = dict(case=path.name, info={k: m[k] for k in FIELDS}, seastar=m.get("seastar", 0),
                   refused=errors, latest=versions[:LANES], pages=before["checkpoint_bank_pages"] + 2)
        p.kill()
        check(p.wait(12) == -signal.SIGKILL, "expected process loss")
    with serve(1, "--ring", limit=2048) as (_, client):
        after = client.info()
        check(after["keys"] == COUNT and not after["scale_reclaim"], "recovery layout")
        for start in range(0, COUNT, 32):
            part = range(start, min(start+32, COUNT))
            check(client.mget([key(i) for i in part]) == [value(i, versions[i]) for i in part],
                  "recovered wrong version")
        row.update(checked=COUNT, reopened=after["commit_generations"])
    return row


if __name__ == "__main__":
    path = Path(sys.argv[1])
    os.sched_setaffinity(0, {9})
    result = run(path)
    (path/"result").write_text(json.dumps(result) + "\n")
    print("verified", path.name, len(result["refused"]), "refused,", result["checked"], "recovered",
          flush=True)
