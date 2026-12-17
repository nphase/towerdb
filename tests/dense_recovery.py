# SPDX-License-Identifier: BUSL-1.1
"""Check every surviving version after grouped writes, process death and offline export."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from hashlib import shake_256
import signal
import subprocess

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


def run(root, mode, snapshot, stats):
    import redis
    from network_trial import process, wait_port
    from spdk_group import serve, connect, env, TRANSPORT
    from wide_trial import groups, key

    ring = mode != "banks"
    layout = ["--ring"] if ring else []
    options = (["--ring", "--async-reclaim", "--coalesce-reclaim", "--ring-start-pct", "94"]
               if ring else ["--async-checkpoint", "--async-appends", "--defer-mirrors"])
    parts = groups(4, COUNT)
    pace = ["--pace-groups"] if mode == "paced" else []
    last = [None] * COUNT

    def send(lane, client, version):
        # One writer per key. A failed operation leaves its previous version
        # as the only acceptable answer, even if a stale record has a valid CRC.
        first = COLD if version else 0
        start = first + lane
        written = []
        for begin in range(start, COUNT, 32 * LANES):
            ids = range(begin, min(begin + 32 * LANES, COUNT), LANES)
            client.socket.sendall(b"".join(encode("SET", key(i), payload(i, version)) for i in ids))
            for i in ids:
                status = reply(client.stream)
                if status == b"+OK":
                    written.append(i)
                else:
                    assert version > 0 and status == b"-OOM storage capacity reached", status
        return written

    with serve(4, "--initialize", "--adaptive-wake", "--poll-us", "250", "--group-sets", "8",
               "--work-budgets", "--async-probes", *options, *pace) as (p, client), ExitStack() as stack:
        assert client.info()["nvme_namespace_pages"] == (16384 if ring else 32768)
        peers = [stack.enter_context(closing(connect())) for _ in range(LANES)]
        acked = 0
        with ThreadPoolExecutor(LANES) as pool:
            for version in range(ROUNDS + 1):
                jobs = [pool.submit(send, lane, peer, version) for lane, peer in enumerate(peers)]
                for job in jobs:
                    accepted = job.result()
                    acked += len(accepted)
                    for i in accepted:
                        last[i] = version
                if not version:
                    assert acked == COUNT
        info = client.info()
        refused = COUNT + (COUNT - COLD) * ROUNDS - acked
        assert info["keys"] == COUNT and info["storage_refusals"] == refused
        assert info["adaptive_wake"] == 1 and not info["rejected_commands"]
        assert info["nvme_namespace_pages"] == (16384 if ring else 32768)
        assert info["pace_groups"] == bool(pace)
        joined = 0
        for owner, part in enumerate(parts):
            prefix = f"reactor_{owner}_"
            assert info[prefix + "keys"] == len(part)
            work = "ring_async_writes" if ring else "append_extents"
            assert info[prefix + work] > 0 and info[prefix + "joined_sets"] > 0
            joined += info[prefix + "joined_sets"]
        assert sum(info[f"reactor_{i}_async_commits"] for i in range(4)) + joined == acked
        assert all(any(last[i] for i in part) for part in parts)
        # Issue a final partial wave. Read exactly one response. Its result
        # is binding. Never infer the outcome of another lane from it.
        final = []
        for part in parts:
            final.extend([i for i in part if i >= COLD][:4])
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

    with serve(4, "--adaptive-wake", *options) as (_, client):
        found = verify(client)
    cmd = ["./towerd", "--file", root/"restored/data/db", "--pages", "4096" if ring else "8192",
           "--keys", "2048", "--shards", "4", "--reactor", "--adaptive-wake", *layout]
    with process(cmd, env=env, stdout=subprocess.DEVNULL) as server:
        wait_port("127.0.0.1", 6380, 10, server)
        with redis.Redis(host="127.0.0.1", port=6380, password=env["TOWER_PASSWORD"],
                         socket_timeout=12) as client:
            assert verify(client) == found
    survived = sum(found[i] == ROUNDS + 1 for i in unresolved)
    older = sum(last[i] < ROUNDS for i in range(COLD, COUNT) if i not in final)
    stops = sum(info.get(f"reactor_{i}_ring_paced_groups", 0) for i in range(4))
    print(f"DENSE layout={mode} paced={stops} acked={acked} refused={refused} "
          f"joined={joined} older={older} final_ack={int(status == b'+OK')} "
          f"unresolved={len(unresolved)} survived={survived} verified={COUNT} restored={COUNT} "
          "export_writes=0 export_unmaps=0", flush=True)
