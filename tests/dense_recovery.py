# SPDX-License-Identifier: BUSL-1.1
"""Check every surviving version after grouped writes, process death and offline export."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import shake_256
import signal
import subprocess
import time

from network import encode, reply

COUNT, COLD, LANES, ROUNDS = 4608, 512, 16, 7


def payload(slot, version):
    return shake_256(b"dense" + slot.to_bytes(8, "little") + bytes([version])).digest(8192)


def reconcile(last, unresolved, slot, got):
    if got == payload(slot, last[slot]):
        return last[slot]
    if slot in unresolved and got == payload(slot, ROUNDS + 1):
        return ROUNDS + 1
    raise ValueError(f"unexpected value for slot {slot} after acknowledged version {last[slot]}")


def mixed_commands(slot, version):
    # Each lane owns its mutable keys. Read the same slot before and after
    # SET, then check one cold slot and neighbors on both sides of the cursor.
    yield "GET", slot
    yield "SET", slot
    yield "GET", slot
    yield "GET", (slot + 53 * version) % COLD
    for stride in (-1, 1):
        yield "GET", COLD + (slot - COLD + stride * LANES) % (COUNT - COLD)
    # 17 GETs per three SETs, including across version boundaries.
    if ((version - 1) * (COUNT - COLD) + slot - COLD) % 3 != 2:
        yield "GET", COLD + (slot - COLD + 97 * LANES) % (COUNT - COLD)


def run(root, mode, snapshot, stats, *, n=4, seastar=False, pace_groups=False,
        trigger=None):
    import redis
    from network_trial import process, wait_port
    from spdk_group import serve, connect, env, TRANSPORT
    from wide_trial import groups, key

    ring = mode != "banks"
    layout = ["--ring"] if ring else []
    options = (["--ring", "--async-reclaim", "--coalesce-reclaim", "--ring-start-pct", str(trigger or 94)]
               if ring else ["--async-checkpoint", "--async-appends", "--defer-mirrors"])
    parts = groups(n, COUNT)
    mixed = mode in ("clean", "commit", "queued")
    if mixed:
        options += ["--resume-gets", mode]
    wake = ["--adaptive-wake"] if n > 1 else []
    poll = ["--poll-us", "250"] if n > 1 else []
    pace = ["--pace-groups"] if mode == "paced" or pace_groups else []
    last = [None] * COUNT

    def send(lane, client, version):
        # One writer per key. A failed operation leaves its previous version
        # as the only acceptable answer, even if a stale record has a valid CRC.
        first = COLD if version else 0
        start = first + lane
        written = checked = 0
        for begin in range(start, COUNT, 32 * LANES):
            ids = range(begin, min(begin + 32 * LANES, COUNT), LANES)
            ops = ([op for i in ids for op in mixed_commands(i, version)]
                   if mixed and version else [("SET", i) for i in ids])
            client.socket.sendall(b"".join(encode(op, key(i), payload(i, version)) if op == "SET"
                                           else encode(op, key(i)) for op, i in ops))
            for op, i in ops:
                status = reply(client.stream)
                if op == "GET":
                    assert i < COLD or i % LANES == lane
                    assert status == payload(i, last[i]), (lane, i, version, last[i])
                    checked += 1
                elif status == b"+OK":
                    last[i] = version
                    written += 1
                else:
                    assert version > 0 and status == b"-OOM storage capacity reached", status
        return written, checked

    with serve(n, "--initialize", *wake, *poll, "--group-sets", "8", "--work-budgets", "--async-probes",
               *options, *pace, seastar=seastar) as (p, client), ExitStack() as stack:
        if n > 1:
            assert client.info()["nvme_namespace_pages"] == (16384 if ring else 32768)
        peers = [stack.enter_context(closing(connect())) for _ in range(LANES)]
        acked = checked = 0
        with ThreadPoolExecutor(LANES) as pool:
            for version in range(ROUNDS + 1):
                jobs = [pool.submit(send, lane, peer, version) for lane, peer in enumerate(peers)]
                for job in jobs:
                    accepted, reads = job.result()
                    acked += accepted
                    checked += reads
                if not version:
                    assert acked == COUNT
                    if trigger:
                        base = client.info()
                        assert base["ring_start_pct"] == trigger and base["checkpoints"] == 0
                        assert base["keys"] == COUNT and base["logical_bytes"] == COUNT * 8468
        info = client.info()
        if trigger and n > 1:
            # GETs may complete before the cleaner's final flush. Sample
            # whole publications, without admitting further writes.
            end = time.monotonic() + 10
            while any(info[f"reactor_{i}_publishing"] for i in range(n)):
                assert time.monotonic() < end, "cleaner still publishing"
                time.sleep(.005)
                info = client.info()
        refused = COUNT + (COUNT - COLD) * ROUNDS - acked
        assert info["keys"] == COUNT and info["storage_refusals"] == refused
        assert info.get("adaptive_wake", 0) == int(n > 1) and not info["rejected_commands"]
        if n > 1:
            assert info["nvme_namespace_pages"] == (16384 if ring else 32768)
        assert info["pace_groups"] == bool(pace)
        joined = commits = resumed = before_clean = reads = stops = queued = 0
        for owner, part in enumerate(parts):
            prefix = f"reactor_{owner}_" if n > 1 else ""
            assert info[prefix + "keys"] == len(part)
            work = "ring_async_writes" if ring else "append_extents"
            assert info[prefix + work] > 0 and info[prefix + "joined_sets"] > 0
            joined += info[prefix + "joined_sets"]
            commits += info[prefix + "async_commits"]
            if pace:
                stops += info[prefix + "ring_paced_groups"]
            if mixed:
                reads += info[prefix + "async_gets"] + info[prefix + "ring_inline_gets"]
                resumed += info[prefix + "ring_resumed_gets"]
                if mode == "queued":
                    queued += info[prefix + "ring_queued_commit_gets"]
                before_clean += info.get(prefix + "ring_before_clean_gets", 0)
        assert commits + joined == acked
        if mixed:
            assert info["resume_gets"] == 1 and info["commit_gets"] == (mode != "clean")
            assert reads == checked == (17 * (COUNT - COLD) * ROUNDS + 2) // 3
            assert info["queued_commit_gets"] == (mode == "queued")
            assert resumed > 0 and (before_clean > 0) == (mode != "clean")
            assert (queued > 0) == (mode == "queued")
            assert queued + before_clean <= (commits - n) * info["read_depth"]
            assert queued + before_clean + resumed <= checked
        if trigger:
            pages = info["pages_written"] - base["pages_written"]
            generations = info["commit_generations"] - base["commit_generations"]
            relocated = sum(info[(f"reactor_{i}_" if n > 1 else "") + "ring_async_extents"]
                            for i in range(n))
            assert info["logical_bytes"] - base["logical_bytes"] == (acked - COUNT) * 8468
            assert generations == commits + info["checkpoints"] + n - base["commit_generations"]
            assert pages == generations + 3 * (acked - COUNT + relocated), (
                pages, generations, acked - COUNT, relocated)
        assert all(any(last[i] for i in part) for part in parts)
        # Issue a final partial wave. Read exactly one response. Its result
        # is binding. Never infer the outcome of another lane from it.
        final = []
        for part in parts:
            final.extend([i for i in part if i >= COLD][:LANES // n])
        assert len(set(final)) == LANES
        frames = [encode("SET", key(i), payload(i, ROUNDS + 1)) for i in final]
        for peer, frame in zip(peers, frames):
            peer.socket.sendall(frame)
        status = reply(peers[0].stream)
        p.kill()
        assert p.wait(12) == -signal.SIGKILL
        if status == b"+OK":
            last[final[0]] = ROUNDS + 1
        else:
            assert status == b"-OOM storage capacity reached", status
        unresolved = set(final[1:])

    before = stats()
    snapshot("backup-tcp", TRANSPORT, root/"saved")
    after = stats()
    assert after[0] > before[0] and after[1:] == before[1:]
    snapshot("restore", root/"saved", root/"restored")

    def verify(client):
        assert client.dbsize() == COUNT
        found = [None] * COUNT
        for part in parts:
            for offset in range(0, len(part), 32):
                ids = part[offset:offset+32]
                got = client.mget([key(i) for i in ids])
                assert len(got) == len(ids)
                for i, value in zip(ids, got):
                    found[i] = reconcile(last, unresolved, i, value)
        assert None not in found
        return found

    reopen = layout if mixed else options
    with serve(n, *wake, *reopen) as (_, client):
        found = verify(client)
    file_pages = (16384 if ring else 32768) // n
    cmd = ["./towerd", "--file", root/"restored/data/db", "--pages", str(file_pages),
           "--keys", str(8192 // n), "--shards", str(n), "--reactor", *wake, *layout]
    with process(cmd, env=env, stdout=subprocess.DEVNULL) as server:
        wait_port("127.0.0.1", 6380, 10, server)
        with redis.Redis(host="127.0.0.1", port=6380, password=env["TOWER_PASSWORD"],
                         socket_timeout=12) as client:
            assert verify(client) == found
    survived = sum(found[i] == ROUNDS + 1 for i in unresolved)
    older = sum(last[i] < ROUNDS for i in range(COLD, COUNT) if i not in final)
    if mixed and n == 1:
        print(f"RESERVE layout={mode} runtime={'seastar' if seastar else 'native'} "
              f"extra={info['ring_extra_slices']} early={info['ring_early_slices']} "
              f"limit={info['ring_limit_hits']}", flush=True)
    detail = (f"runtime={'seastar' if seastar else 'native'} owners={n} checked={checked} "
              f"resumed={resumed} before_clean={before_clean} " if mixed else "")
    if mode == "queued":
        detail += f"queued={queued} pacing={int(bool(pace))} "
    if trigger:
        detail += (f"trigger={trigger} pages={pages} generations={generations} "
                   f"cleanings={info['checkpoints']} relocated={relocated} ")
    print(f"DENSE layout={mode} {detail}paced={stops} acked={acked} refused={refused} "
          f"joined={joined} older={older} final_ack={int(status == b'+OK')} "
          f"unresolved={len(unresolved)} survived={survived} verified={COUNT} restored={COUNT} "
          "export_writes=0 export_unmaps=0", flush=True)
