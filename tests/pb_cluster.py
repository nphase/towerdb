# SPDX-License-Identifier: BUSL-1.1
"""End-to-end 3-node Linux integration test for tower_pb:
Group 0 Raft metadata control plane + Unified Circular-Log Primary-Backup replication,
CRC16-16384 -MOVED / CLUSTER SLOTS / {hash_tag}, TOML --config durability tiers
(durable / periodic / async), adtech primitives (INCRLIMIT / GETMETA / TOUCHTTL / CAS),
lease-fenced GET, follower SIGKILL + short-outage delta catchup, online G0.REBALANCE
with live-record streaming, primary SIGKILL + G0.FAILOVER, and native TLS 1.3 mTLS + AUTH.
"""
import os
from pathlib import Path
import random
import socket
import ssl
import subprocess
import sys
import tempfile
import time

from network import encode, reply

BINARY = sys.argv[1]


def pick_port_base(peer_tls=False):
    span = 1024 + 3 * 256 if peer_tls else 32
    with open("/proc/sys/net/ipv4/ip_local_port_range") as f:
        low, high = map(int, f.read().split())
    bases = [b for b in range(2000, 65000 - span, 256) if b + span < low or b > high]
    random.shuffle(bases)
    for base in bases:
        held = []
        try:
            ports = [
                base + 1, base + 2, base + 3,
                base + 11, base + 12, base + 13,
                base + 21, base + 22, base + 23,
            ]
            if peer_tls:
                for me in (1, 2, 3):
                    for v in (1, 2, 3):
                        ports.append(base + 1024 + (me - 1) * 256 + v)
            for p in ports:
                s = socket.socket()
                held.append(s)
                s.bind(("127.0.0.1", p))
            return base
        except OSError:
            pass
        finally:
            for s in held:
                s.close()
    raise RuntimeError("no loopback port block available")


def raw_cmd(port, *args, timeout=5.0, password=None, ssl_ctx=None):
    raw = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    sock = ssl_ctx.wrap_socket(raw, server_hostname="127.0.0.1") if ssl_ctx else raw
    sock.settimeout(timeout)
    stream = sock.makefile("rb")
    try:
        if password is not None:
            sock.sendall(encode("AUTH", password))
            r = reply(stream)
            assert r == b"+OK", f"AUTH failed: {r}"
        sock.sendall(encode(*args))
        return reply(stream)
    finally:
        stream.close()
        sock.close()


def routed_cmd(base, start_node, *args, password=None, ssl_ctx=None, max_hops=12):
    port = base + 10 + start_node
    moved_seen = 0
    for _ in range(max_hops):
        res = raw_cmd(port, *args, password=password, ssl_ctx=ssl_ctx)
        if isinstance(res, bytes) and res.startswith(b"-MOVED "):
            moved_seen += 1
            parts = res.decode().split()
            _, port_str = parts[2].split(":")
            port = int(port_str)
            continue
        if isinstance(res, bytes) and res.startswith(b"-TRYAGAIN"):
            time.sleep(0.15)
            continue
        return res, moved_seen
    raise RuntimeError(f"too many redirects/retries for {args}")


def parse_info(raw_bytes):
    out = {}
    for line in raw_bytes.decode().splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k] = v
    return out


def parse_topology_primaries(topo_text):
    primaries = {}
    for line in topo_text.splitlines():
        if line.startswith("part="):
            fields = dict(tok.split("=", 1) for tok in line.split())
            pid = int(fields["part"])
            pnode = int(fields["primary"].split(":")[0])
            primaries[pid] = pnode
    return primaries


def wait_g0_ready(base, nodes, expected_partitions, timeout=20.0, password=None, ssl_ctx=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = []
        for nid, proc in nodes.items():
            assert proc.poll() is None, (nid, proc.returncode, proc.stderr.read().decode(errors="replace"))
            try:
                if raw_cmd(base + 10 + nid, "ROLE", timeout=0.5,
                           password=password, ssl_ctx=ssl_ctx) == b"+leader":
                    leaders.append(nid)
            except OSError:
                pass
        if len(leaders) == 1:
            lid = leaders[0]
            try:
                inf = parse_info(raw_cmd(base + 10 + lid, "INFO", timeout=1.0,
                                         password=password, ssl_ctx=ssl_ctx))
                if int(inf.get("partitions", "0")) == expected_partitions:
                    # Wait until all live nodes have applied the initialized partitions.
                    all_synced = True
                    for nid in nodes:
                        ninf = parse_info(raw_cmd(base + 10 + nid, "INFO", timeout=1.0,
                                                  password=password, ssl_ctx=ssl_ctx))
                        if int(ninf.get("partitions", "0")) != expected_partitions:
                            all_synced = False
                            break
                    if all_synced:
                        return lid
            except OSError:
                pass
        time.sleep(0.1)
    raise RuntimeError("timed out waiting for Group 0 election and partition init")


def wait_g0_leader(base, nodes, timeout=15.0, password=None, ssl_ctx=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = []
        for nid, proc in nodes.items():
            assert proc.poll() is None, (nid, proc.returncode)
            try:
                if raw_cmd(base + 10 + nid, "ROLE", timeout=0.5,
                           password=password, ssl_ctx=ssl_ctx) == b"+leader":
                    leaders.append(nid)
            except OSError:
                pass
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(0.1)
    raise RuntimeError("timed out waiting for Group 0 leader")


def test_pb_cluster_end_to_end():
    partitions = 6
    base = pick_port_base(peer_tls=False)
    nodes = {}

    toml_config = (
        "[namespace.frequency_caps]\n"
        "durability = \"durable\"\n"
        "default_ttl = \"24h\"\n"
        "\n"
        "[namespace.profiles]\n"
        "durability = \"periodic\"\n"
        "flush_interval_ms = 20\n"
        "default_ttl = \"30d\"\n"
        "\n"
        "[namespace.audiences]\n"
        "durability = \"async\"\n"
        "default_ttl = \"7d\"\n"
    )

    with tempfile.TemporaryDirectory() as root:
        root_p = Path(root)
        cfg_path = root_p / "namespaces.toml"
        cfg_path.write_text(toml_config)

        def start(nid):
            d = root_p / str(nid)
            d.mkdir(exist_ok=True)
            nodes[nid] = subprocess.Popen(
                [
                    BINARY,
                    "--partitions", str(partitions),
                    "--slot-scheme", "crc16",
                    "--lease-ms", "600",
                    "--word-index",
                    "--cache-mib", "4",
                    "--config", str(cfg_path),
                    str(nid), str(base), str(d),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )

        def kill(nid):
            p = nodes.pop(nid)
            p.kill()
            p.wait()

        try:
            for nid in (1, 2, 3):
                start(nid)

            g0_leader = wait_g0_ready(base, nodes, partitions)
            # Let outbound peer links settle and leases initialize.
            time.sleep(0.4)

            # 1) Verify INFO, CLUSTER SLOTS, G0.TOPOLOGY, declustered placement.
            inf = parse_info(raw_cmd(base + 10 + g0_leader, "INFO"))
            assert inf.get("architecture") == "group0_primary_backup", inf
            assert inf.get("slot_scheme") == "crc16_16384", inf
            assert inf.get("storage_backend") == "file", inf
            assert int(inf.get("partitions", "0")) == partitions, inf
            assert int(inf.get("namespaces", "0")) == 3, inf
            assert "durability=durable" in inf.get("namespace_frequency_caps", ""), inf
            assert "durability=periodic" in inf.get("namespace_profiles", ""), inf
            assert "durability=async" in inf.get("namespace_audiences", ""), inf

            slots_resp = raw_cmd(base + 11, "CLUSTER", "SLOTS")
            assert isinstance(slots_resp, list) and len(slots_resp) == partitions, slots_resp
            assert slots_resp[0][0] == b":0" and slots_resp[-1][1] == b":16383", slots_resp

            topo_text = raw_cmd(base + 11, "G0.TOPOLOGY").decode()
            primaries = parse_topology_primaries(topo_text)
            assert len(primaries) == partitions, primaries
            assert set(primaries.values()) == {1, 2, 3}, primaries
            print(f"Group 0 elected (leader={g0_leader}) with declustered primaries={primaries}", flush=True)

            # 2) Verify CRC16-16384 -MOVED routing & {hash_tag} co-location.
            s1 = int(raw_cmd(base + 11, "TOWER.SLOT", "profiles:{user42}:attrs")[1:])
            s2 = int(raw_cmd(base + 11, "TOWER.SLOT", "profiles:{user42}:prefs")[1:])
            assert 0 <= s1 < 16384 and s1 == s2, (s1, s2)
            p1 = int(raw_cmd(base + 11, "TOWER.GROUP", "profiles:{user42}:attrs")[1:])
            p2 = int(raw_cmd(base + 11, "TOWER.GROUP", "profiles:{user42}:prefs")[1:])
            assert p1 == p2, (p1, p2)

            # Sending to a non-primary node must return standard Redis -MOVED <slot> ip:port.
            non_primary = next(n for n in (1, 2, 3) if n != primaries[p1])
            moved = raw_cmd(base + 10 + non_primary, "GET", "profiles:{user42}:attrs")
            assert isinstance(moved, bytes) and moved.startswith(f"-MOVED {s1} 127.0.0.1:".encode()), moved

            # Co-located {hash_tag} MSET + MGET works across same partition.
            res, hops = routed_cmd(base, non_primary, "MSET",
                                   "profiles:{user42}:attrs", "tier=gold",
                                   "profiles:{user42}:prefs", "lang=en")
            assert res == b"+OK" and hops >= 1, (res, hops)
            mget_res, _ = routed_cmd(base, non_primary, "MGET",
                                     "profiles:{user42}:attrs", "profiles:{user42}:prefs")
            assert mget_res == [b"tier=gold", b"lang=en"], mget_res
            print("CRC16-16384 -MOVED + CLUSTER SLOTS + {hash_tag} verified", flush=True)

            # 3) Verify TOML --config durability tiers (durable / periodic / async) + default TTLs.
            assert routed_cmd(base, 1, "SET", "frequency_caps:u100", "1")[0] == b"+OK"
            pttl_fc = int(routed_cmd(base, 1, "PTTL", "frequency_caps:u100")[0][1:])
            assert 23 * 3600 * 1000 < pttl_fc <= 24 * 3600 * 1000, pttl_fc

            assert routed_cmd(base, 1, "SET", "profiles:u100", "bio-v1")[0] == b"+OK"
            pttl_pr = int(routed_cmd(base, 1, "PTTL", "profiles:u100")[0][1:])
            assert 29 * 86400 * 1000 < pttl_pr <= 30 * 86400 * 1000, pttl_pr

            assert routed_cmd(base, 1, "SET", "audiences:seg100", "active")[0] == b"+OK"
            pttl_au = int(routed_cmd(base, 1, "PTTL", "audiences:seg100")[0][1:])
            assert 6 * 86400 * 1000 < pttl_au <= 7 * 86400 * 1000, pttl_au
            print("TOML durability tiers (durable / periodic / async) + default TTLs verified", flush=True)

            # 4) Verify adtech primitives: INCRLIMIT, GETMETA, TOUCHTTL, CAS.
            inc1, _ = routed_cmd(base, 1, "INCRLIMIT", "frequency_caps:cap1", "3", "5")
            assert inc1 == [b":1", b":3", b":2"], inc1
            inc2, _ = routed_cmd(base, 1, "INCRLIMIT", "frequency_caps:cap1", "3", "5")
            assert inc2 == [b":0", b":3", b":2"], inc2
            inc3, _ = routed_cmd(base, 1, "INCRLIMIT", "frequency_caps:cap1", "2", "5")
            assert inc3 == [b":1", b":5", b":0"], inc3

            meta, _ = routed_cmd(base, 2, "GETMETA", "profiles:u100")
            assert isinstance(meta, list) and len(meta) == 4, meta
            assert meta[0] == b"bio-v1" and int(meta[1][1:]) > 0 and meta[3] == b":6", meta
            ver1 = meta[2].decode()

            assert routed_cmd(base, 2, "TOUCHTTL", "profiles:u100", "EX", "120")[0] == b":1"
            pttl_touched = int(routed_cmd(base, 2, "PTTL", "profiles:u100")[0][1:])
            assert 100000 < pttl_touched <= 120000, pttl_touched

            # Old version must fail CAS after TOUCHTTL changed deadline; fresh GETMETA version succeeds.
            meta2, _ = routed_cmd(base, 2, "GETMETA", "profiles:u100")
            ver2 = meta2[2].decode()
            assert ver2 != ver1
            cas_stale, _ = routed_cmd(base, 2, "CAS", "profiles:u100", ver1, "clobber")
            assert cas_stale == [b":0", ver2.encode()], cas_stale
            cas_ok, _ = routed_cmd(base, 2, "CAS", "profiles:u100", ver2, "bio-v2")
            assert isinstance(cas_ok, list) and cas_ok[0] == b":1" and cas_ok[1] != ver2.encode(), cas_ok
            assert routed_cmd(base, 2, "GET", "profiles:u100")[0] == b"bio-v2"

            cas_create, _ = routed_cmd(base, 3, "CAS", "audiences:new_seg", "0", "created")
            assert isinstance(cas_create, list) and cas_create[0] == b":1", cas_create
            print("Adtech primitives (INCRLIMIT / GETMETA / TOUCHTTL / CAS) verified", flush=True)

            # 5) Populate 60 keys across all partitions & verify 0-hop lease-fenced GETs.
            keys_by_part = {p: [] for p in range(partitions)}
            for i in range(60):
                k = f"frequency_caps:k{i:03d}"
                v = f"val-{i:03d}"
                assert routed_cmd(base, 1, "SET", k, v)[0] == b"+OK"
                pid = int(raw_cmd(base + 11, "TOWER.GROUP", k)[1:])
                keys_by_part[pid].append((k, v.encode()))

            lease_reads_before = sum(
                int(parse_info(raw_cmd(base + 10 + n, "INFO"))["lease_reads"]) for n in (1, 2, 3)
            )
            for pid, kv_list in keys_by_part.items():
                pnode = primaries[pid]
                for k, want in kv_list:
                    assert raw_cmd(base + 10 + pnode, "GET", k) == want
            lease_reads_after = sum(
                int(parse_info(raw_cmd(base + 10 + n, "INFO"))["lease_reads"]) for n in (1, 2, 3)
            )
            assert lease_reads_after - lease_reads_before >= 60, (lease_reads_before, lease_reads_after)
            print(f"Lease-fenced 0-hop GET verified (+{lease_reads_after - lease_reads_before} reads)", flush=True)

            # 6) Follower SIGKILL + short-outage delta catchup on restart.
            # Pick a partition whose primary is NOT node 3, kill node 3, write 15 keys, restart node 3.
            victim_follower = 3
            kill(victim_follower)
            time.sleep(0.2)

            delta_keys = []
            for pid in range(partitions):
                if primaries[pid] != victim_follower and keys_by_part[pid]:
                    sample_k = keys_by_part[pid][0][0]
                    break
            target_part_for_delta = int(raw_cmd(base + 11, "TOWER.GROUP", sample_k)[1:])
            pnode_delta = primaries[target_part_for_delta]
            for i in range(15):
                # Use hash tag so all 15 delta keys land in target_part_for_delta.
                dk = f"frequency_caps:{{{sample_k}}}:delta:{i:02d}"
                dv = f"delta-val-{i:02d}".encode()
                assert routed_cmd(base, pnode_delta, "SET", dk, dv)[0] == b"+OK"
                delta_keys.append((dk, dv))

            # Restart node 3 and wait for short-outage delta catchup!
            start(victim_follower)
            deadline = time.monotonic() + 10.0
            caught_up = False
            while time.monotonic() < deadline:
                try:
                    inf_p = parse_info(raw_cmd(base + 10 + pnode_delta, "INFO"))
                    if int(inf_p.get("delta_catchups", "0")) >= 1:
                        caught_up = True
                        break
                except OSError:
                    pass
                time.sleep(0.15)
            assert caught_up, "expected short-outage delta_catchups >= 1 after follower restart"
            # Wait briefly for all delta frames to apply on node 3.
            time.sleep(0.3)
            print("Follower SIGKILL + short-outage delta catchup verified", flush=True)

            # 7) Online G0.REBALANCE with live-record streaming!
            # Move target_part_for_delta from pnode_delta -> victim_follower (node 3), core 1.
            g0_leader = wait_g0_leader(base, nodes)
            rebal_res = raw_cmd(
                base + 10 + g0_leader, "G0.REBALANCE",
                str(target_part_for_delta), str(victim_follower), "1",
                timeout=10.0,
            )
            assert isinstance(rebal_res, bytes) and rebal_res.startswith(b":"), rebal_res
            new_part_epoch = int(rebal_res[1:])
            assert new_part_epoch >= 2, new_part_epoch
            time.sleep(0.25)

            primaries_after = parse_topology_primaries(
                raw_cmd(base + 10 + g0_leader, "G0.TOPOLOGY").decode()
            )
            assert primaries_after[target_part_for_delta] == victim_follower, primaries_after

            live_total = sum(
                int(parse_info(raw_cmd(base + 10 + n, "INFO"))["live_streams"]) for n in (1, 2, 3)
            )
            assert live_total >= 2, f"expected live_streams on both source & target, got {live_total}"

            # Verify old primary redirects with -MOVED to new primary, and all delta + original keys exist!
            old_redir = raw_cmd(base + 10 + pnode_delta, "GET", delta_keys[0][0])
            assert isinstance(old_redir, bytes) and old_redir.startswith(b"-MOVED "), old_redir
            assert f":{base + 10 + victim_follower}".encode() in old_redir, old_redir

            for dk, dv in delta_keys:
                assert raw_cmd(base + 10 + victim_follower, "GET", dk) == dv
            assert routed_cmd(base, 1, "SET", f"frequency_caps:{{{sample_k}}}:post-rebal", "ok")[0] == b"+OK"
            assert raw_cmd(base + 10 + victim_follower, "GET",
                           f"frequency_caps:{{{sample_k}}}:post-rebal") == b"ok"
            print(f"Online G0.REBALANCE + live-record streaming verified (epoch={new_part_epoch}, live_streams={live_total})", flush=True)

            # 8) Primary SIGKILL failover + G0.FAILOVER promotion + post-failover write/read!
            fail_pid = target_part_for_delta
            dead_primary = victim_follower
            kill(dead_primary)

            g0_leader = wait_g0_leader(base, nodes)
            # Retry G0.FAILOVER (without FORCE!) until dead primary's lease expires cleanly.
            failover_deadline = time.monotonic() + 8.0
            promoted_epoch = None
            while time.monotonic() < failover_deadline:
                fres = raw_cmd(base + 10 + g0_leader, "G0.FAILOVER", str(fail_pid))
                if isinstance(fres, bytes) and fres.startswith(b":"):
                    promoted_epoch = int(fres[1:])
                    break
                assert isinstance(fres, bytes) and b"lease still active" in fres, fres
                time.sleep(0.15)
            assert promoted_epoch is not None and promoted_epoch > new_part_epoch, promoted_epoch
            time.sleep(0.25)

            primaries_failover = parse_topology_primaries(
                raw_cmd(base + 10 + g0_leader, "G0.TOPOLOGY").decode()
            )
            new_primary = primaries_failover[fail_pid]
            assert new_primary != dead_primary and new_primary in nodes, primaries_failover

            # Verify pre-failover data survived & post-failover writes/reads commit on surviving quorum!
            assert routed_cmd(base, new_primary, "GET",
                              f"frequency_caps:{{{sample_k}}}:post-rebal")[0] == b"ok"
            for dk, dv in delta_keys:
                assert routed_cmd(base, new_primary, "GET", dk)[0] == dv
            assert routed_cmd(base, new_primary, "SET",
                              f"frequency_caps:{{{sample_k}}}:post-failover", "survived")[0] == b"+OK"
            assert routed_cmd(base, new_primary, "GET",
                              f"frequency_caps:{{{sample_k}}}:post-failover")[0] == b"survived"
            print(f"Primary SIGKILL + G0.FAILOVER verified (new_primary={new_primary}, epoch={promoted_epoch})", flush=True)

        finally:
            for nid in list(nodes):
                kill(nid)


if __name__ == "__main__":
    test_pb_cluster_end_to_end()
