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
from wide_trial import key as full_key

LANES, ROUNDS = 16, 20
FIELDS = ("durability", "ring", "keys", "cache_mib", "async_reclaim", "group_sets", "pace_groups",
          "scale_reclaim", "ring_start_pct", "ring_limit_hits", "ring_early_slices", "ring_extra_slices",
          "ring_scaled_slices", "ring_paced_groups", "ring_async_commits", "ring_async_extents",
          "storage_refusals", "key_limit_refusals", "rejected_commands", "joined_sets", "async_commits",
          "logical_bytes", "pages_written", "checkpoints", "commit_generations", "ring_wraps",
          "ring_relocated_pages", "reactor_queue_peak", "async_expiry", "expiry_budget")


def cleaning(policy):
    options = OPTIONS[OPTIONS.index("--ring"):]
    start = {"fixed": 94, "scaled": 94, "low": 90, "both": 90, "mid": 93, "lead": 93,
             "single": 93, "packed": 93}
    check(policy in start, "unexpected policy")
    options[options.index("--ring-start-pct")+1] = str(start[policy])
    if policy in ("scaled", "both", "lead", "single", "packed"):
        options.append("--scale-reclaim")
    if policy == "packed":
        options.append("--pack-reclaim")
    return options


def run(path):
    _, layout, runtime, policy, rep = path.name.split("-")
    check(layout in ("burst", "width"), "unexpected record layout")
    count = 1716 if layout == "width" else 1149

    def widths(i):
        if i < LANES or layout == "burst":
            return 256, 8192
        return ((8, 1024), (64, 4096), (256, 8192))[(i - LANES) % 3]

    def key(i):
        return full_key(i)[:widths(i)[0]]

    def value(i, version):
        return i.to_bytes(8, "little") + bytes([version]) * (widths(i)[1] - 8)

    check(runtime in ("native", "seastar") and rep in ("1", "2"), "unexpected case")
    if runtime == "native" and policy == "fixed" and rep == "1":
        refused(1, b"--scale-reclaim requires", "--scale-reclaim")
        refused(1, b"--scale-reclaim requires", "--ring", "--async-reclaim",
                "--group-sets", "8", "--scale-reclaim")
    options = cleaning(policy)
    versions = [0] * count
    errors = []
    with serve(1, "--initialize", *options, limit=2048, seastar=runtime == "seastar") as (p, client), \
            ExitStack() as stack:
        # Wait after each initial write to fix the on-device order.
        for i in range(count):
            check(client.set(key(i), value(i, 0)), "initial SET")
        before = client.info()
        check(before["async_commits"] == count and before["keys"] == count and
              not before["checkpoints"] and before["checkpoint_bank_pages"] == 4094 and
              before["checkpoint_active_pages"] == 3447, "preload")
        check(before["ring_extents"] == count, "sealed extent count")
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
        if policy in ("single", "packed"):
            row["info"].update(pack_reclaim=m["pack_reclaim"],
                               ring_packed_pages_saved=m.get("ring_packed_pages_saved", 0))
        row.update(initial_extents=before["ring_extents"], initial_pages=before["checkpoint_active_pages"])
        p.kill()
        check(p.wait(12) == -signal.SIGKILL, "expected process loss")
    with serve(1, "--ring", limit=2048) as (_, client):
        after = client.info()
        check(after["keys"] == count and not after["scale_reclaim"], "recovery layout")
        for start in range(0, count, 32):
            part = range(start, min(start+32, count))
            check(client.mget([key(i) for i in part]) == [value(i, versions[i]) for i in part],
                  "recovered wrong version")
        row.update(checked=count, reopened=after["commit_generations"],
                   recovered_extents=after["ring_extents"])
    return row


if __name__ == "__main__":
    path = Path(sys.argv[1])
    os.sched_setaffinity(0, {9})
    result = run(path)
    (path/"result").write_text(json.dumps(result) + "\n")
    print("verified", path.name, len(result["refused"]), "refused,", result["checked"], "recovered",
          flush=True)
