# SPDX-License-Identifier: BUSL-1.1
"""End-to-end integration test for multi-group partitioned Raft replication,
-MOVED routing, leader-lease / ReadIndex zero-log-growth reads, online cross-group
slot rebalancing, failover, and native TLS 1.3 mTLS + AUTH on tower_cluster.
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

from network import Client, encode, reply

BINARY = sys.argv[1]
CTL_BINARY = sys.argv[2] if len(sys.argv) > 2 else None


def pick_port_base(groups=4, peer_tls=False):
    span = 1024 + 3 * 256 if peer_tls else (groups * 16 + 16)
    with open("/proc/sys/net/ipv4/ip_local_port_range") as f:
        low, high = map(int, f.read().split())
    bases = [b for b in range(2000, 65000 - span, 256) if b + span < low or b > high]
    random.shuffle(bases)
    for base in bases:
        held = []
        try:
            ports = [base + 11, base + 12, base + 13]
            for g in range(groups):
                for v in (1, 2, 3):
                    ports.append(base + g * 16 + v)
                    if peer_tls:
                        for me in (1, 2, 3):
                            ports.append(base + 1024 + (me - 1) * 256 + g * 4 + v)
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


def routed_cmd(base, start_node, *args, password=None, ssl_ctx=None, max_hops=8):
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
    raise RuntimeError(f"too many redirects for {args}")


def parse_info(raw_bytes):
    out = {}
    for line in raw_bytes.decode().splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k] = v
    return out


def wait_all_groups_elected(base, nodes, groups, timeout=20.0, password=None, ssl_ctx=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        leaders = {}
        ok = True
        for g in range(groups):
            found = []
            for nid in nodes:
                try:
                    if raw_cmd(base + 10 + nid, "ROLE", str(g), timeout=0.5,
                               password=password, ssl_ctx=ssl_ctx) == b"+leader":
                        found.append(nid)
                except OSError:
                    pass
            if len(found) != 1:
                ok = False
                break
            leaders[g] = found[0]
        if ok:
            return leaders
        time.sleep(0.1)
    raise RuntimeError("timed out waiting for all Raft groups to elect leaders")


def test_multigroup_plain():
    groups = 4
    base = pick_port_base(groups)
    nodes = {}
    with tempfile.TemporaryDirectory() as root:
        def start(nid):
            d = Path(root) / str(nid)
            d.mkdir(exist_ok=True)
            nodes[nid] = subprocess.Popen(
                [BINARY, "--groups", str(groups), "--lease-ms", "400",
                 str(nid), str(base), str(d)],
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
            )

        def kill(nid):
            p = nodes.pop(nid)
            p.kill()
            p.wait()

        try:
            for nid in (1, 2, 3):
                start(nid)
            leaders = wait_all_groups_elected(base, nodes, groups)
            print(f"4-group leaders elected: {leaders}", flush=True)

            # Check CLUSTER SLOTS, TOWER.TOPOLOGY, TOWER.ROLES, TOWER.CLUSTER VOTERS
            slots_resp = raw_cmd(base + 11, "CLUSTER", "SLOTS")
            assert isinstance(slots_resp, list) and len(slots_resp) == groups, slots_resp
            topo = raw_cmd(base + 11, "TOWER.TOPOLOGY").decode()
            assert "epoch=1 groups=4" in topo, topo
            for g in range(groups):
                voters = raw_cmd(base + 11, "TOWER.CLUSTER", "VOTERS", str(g)).decode()
                assert voters.count(":voter") == 3, voters

            # Write 200 keys always starting from node 1 so -MOVED redirects are exercised
            total_redirects = 0
            by_group = {g: [] for g in range(groups)}
            for i in range(200):
                k = f"mg:key:{i:04d}"
                v = f"val-{i:04d}".encode()
                res, hops = routed_cmd(base, 1, "SET", k, v)
                assert res == b"+OK", (k, res)
                total_redirects += hops
                g_resp, _ = routed_cmd(base, 1, "TOWER.GROUP", k)
                by_group[int(g_resp[1:])].append(k)
            assert all(len(v) > 10 for v in by_group.values()), {g: len(v) for g, v in by_group.items()}
            print(f"wrote 200 keys across 4 groups ({ {g: len(v) for g, v in by_group.items()} }), redirects={total_redirects}", flush=True)

            # Prove ReadIndex (raft_barrier) + monotonic leader-lease reads:
            # 1) After sleeping past the 400ms lease, 200 GETs trigger only 1-2 raft_barrier
            #    calls per group (not 1 per GET), renewing each group's leader lease.
            time.sleep(0.45)
            applied_before = {}
            for g, lid in leaders.items():
                inf = parse_info(raw_cmd(base + 10 + lid, "INFO"))
                applied_before[g] = int(inf[f"group_{g}_last_applied"])

            for i in range(200):
                k = f"mg:key:{i:04d}"
                want = f"val-{i:04d}".encode()
                got, _ = routed_cmd(base, 2, "GET", k)
                assert got == want, (k, got, want)

            total_lease_reads = 0
            total_barrier_reads = 0
            applied_after_barrier = {}
            for g, lid in leaders.items():
                inf = parse_info(raw_cmd(base + 10 + lid, "INFO"))
                after = int(inf[f"group_{g}_last_applied"])
                br = int(inf[f"group_{g}_barrier_reads"])
                lr = int(inf[f"group_{g}_lease_reads"])
                assert after - applied_before[g] <= br, (
                    f"group {g} Raft log grew more than barrier count ({br}): {applied_before[g]} -> {after}"
                )
                applied_after_barrier[g] = after
                total_lease_reads += lr
                total_barrier_reads += br
            assert total_barrier_reads >= groups, total_barrier_reads
            assert total_lease_reads >= 180, total_lease_reads

            # 2) While leases are active (over persistent leader connections, <10ms total),
            #    100 GETs across all 4 groups must add EXACTLY 0 Raft entries!
            conns = {nid: Client(base + 10 + nid) for nid in (1, 2, 3)}
            try:
                for g in range(groups):
                    c = conns[leaders[g]]
                    for k in by_group[g][:25]:
                        want = f"val-{int(k.split(':')[-1]):04d}".encode()
                        assert c("GET", k) == want
            finally:
                for c in conns.values():
                    c.close()
            for g, lid in leaders.items():
                inf = parse_info(raw_cmd(base + 10 + lid, "INFO"))
                after = int(inf[f"group_{g}_last_applied"])
                assert after == applied_after_barrier[g], (
                    f"group {g} Raft log grew during active lease: {applied_after_barrier[g]} -> {after}"
                )
            print(f"zero-log-growth lease + ReadIndex reads passed (barrier_reads={total_barrier_reads}, lease_reads={total_lease_reads}+100)", flush=True)

            # Failover test: kill node 1, verify all 4 groups retain quorum & serve reads/writes
            kill(1)
            leaders = wait_all_groups_elected(base, nodes, groups)
            for i in range(0, 200, 10):
                k = f"mg:key:{i:04d}"
                got, _ = routed_cmd(base, 2, "GET", k)
                assert got == f"val-{i:04d}".encode()
            res, _ = routed_cmd(base, 2, "SET", "mg:after-failover", "alive")
            assert res == b"+OK"
            start(1)
            time.sleep(1.5)
            leaders = wait_all_groups_elected(base, nodes, groups)
            print("4-group failover and catch-up passed", flush=True)

            # Online 3-phase cross-group slot rebalancing (TOWER.FENCE -> TOWER.IMPORT -> TOWER.COMMIT_MOVE)
            mig_key = by_group[0][0]
            mig_slot = int(routed_cmd(base, 1, "TOWER.SLOT", mig_key)[0][1:])
            dst_group = 3
            new_epoch = 2

            # Phase 1: fence & export on source group 0 leader
            src_leader = leaders[0]
            payload = raw_cmd(base + 10 + src_leader, "TOWER.FENCE", str(mig_slot), str(dst_group), str(new_epoch))
            assert isinstance(payload, bytes) and payload.startswith(b"TWRXFER1"), payload
            # Writes to fenced slot must be rejected with -TRYAGAIN
            fenced_res = raw_cmd(base + 10 + src_leader, "SET", mig_key, "blocked")
            assert fenced_res.startswith(b"-TRYAGAIN"), fenced_res

            # Phase 2: import on destination group 3 leader
            dst_leader = leaders[dst_group]
            imp = raw_cmd(base + 10 + dst_leader, "TOWER.IMPORT", payload)
            assert isinstance(imp, bytes) and imp.startswith(b":") and int(imp[1:]) >= 1, imp

            # Phase 3: cut over & tombstone on source group 0 leader (explicit src_group=0)
            cut = raw_cmd(base + 10 + src_leader, "TOWER.COMMIT_MOVE",
                          str(mig_slot), "0", str(dst_group), str(new_epoch))
            assert cut == b":1", cut
            # Sync remaining groups' local topology maps
            for g in (1, 2):
                assert raw_cmd(base + 10 + leaders[g], "TOWER.TOPOLOGY_SYNC",
                               str(mig_slot), str(dst_group), str(new_epoch), str(g)) == b"+OK"
            time.sleep(0.3)

            # Verify key now lives in group 3 and survives a full 3-node restart!
            g_after, _ = routed_cmd(base, 1, "TOWER.GROUP", mig_key)
            assert int(g_after[1:]) == dst_group, g_after
            got, _ = routed_cmd(base, 1, "GET", mig_key)
            assert got == f"val-{int(mig_key.split(':')[-1]):04d}".encode(), got
            assert routed_cmd(base, 1, "SET", mig_key, "post-migrate")[0] == b"+OK"

            # Also verify towerctl rebalance end-to-end if towerctl path was supplied!
            if CTL_BINARY:
                mig_key2 = by_group[1][0]
                res_ctl = subprocess.run(
                    [CTL_BINARY, "rebalance", "--key", mig_key2, "127.0.0.1", str(base + 11), "2"],
                    check=True, capture_output=True, text=True, timeout=30,
                )
                assert "rebalanced " in res_ctl.stdout and "src=1 dst=2" in res_ctl.stdout, res_ctl.stdout
                g_ctl, _ = routed_cmd(base, 1, "TOWER.GROUP", mig_key2)
                assert int(g_ctl[1:]) == 2, g_ctl
                got2, _ = routed_cmd(base, 1, "GET", mig_key2)
                assert got2 == f"val-{int(mig_key2.split(':')[-1]):04d}".encode(), got2
                print(f"towerctl rebalance (plain TCP) passed: {res_ctl.stdout.strip()}", flush=True)

            for nid in (1, 2, 3):
                kill(nid)
            for nid in (1, 2, 3):
                start(nid)
            leaders = wait_all_groups_elected(base, nodes, groups)
            assert routed_cmd(base, 1, "GET", mig_key)[0] == b"post-migrate"
            assert routed_cmd(base, 1, "GET", "mg:after-failover")[0] == b"alive"
            print("3-phase online cross-group slot rebalance + full restart passed", flush=True)
        finally:
            for nid in list(nodes):
                kill(nid)


def make_mtls_certs(d: Path):
    def run(*cmd):
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    run("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
        "-nodes", "-keyout", str(d / "ca.key"), "-out", str(d / "ca.crt"), "-days", "1", "-subj", "/CN=ca")
    (d / "ext.cnf").write_text("subjectAltName=IP:127.0.0.1\n")
    run("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
        "-nodes", "-keyout", str(d / "server.key"), "-out", str(d / "server.csr"), "-subj", "/CN=127.0.0.1")
    run("openssl", "x509", "-req", "-in", str(d / "server.csr"), "-CA", str(d / "ca.crt"),
        "-CAkey", str(d / "ca.key"), "-CAcreateserial", "-out", str(d / "server.crt"),
        "-days", "1", "-extfile", str(d / "ext.cnf"))
    (d / "server.pem").write_text((d / "server.crt").read_text() + (d / "server.key").read_text())
    run("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
        "-nodes", "-keyout", str(d / "client.key"), "-out", str(d / "client.csr"), "-subj", "/CN=client")
    run("openssl", "x509", "-req", "-in", str(d / "client.csr"), "-CA", str(d / "ca.crt"),
        "-CAkey", str(d / "ca.key"), "-CAcreateserial", "-out", str(d / "client.crt"), "-days", "1")


def test_multigroup_mtls():
    groups = 2
    base = pick_port_base(groups, peer_tls=True)
    password = "mtls-cluster-secret"
    nodes = {}
    with tempfile.TemporaryDirectory() as root:
        root_p = Path(root)
        make_mtls_certs(root_p)
        env = dict(
            os.environ,
            TOWER_PASSWORD=password,
            TOWER_SERVER_PEM=str(root_p / "server.pem"),
            TOWER_CLIENT_CA=str(root_p / "ca.crt"),
            TOWER_PEER_PEM=str(root_p / "server.pem"),
            TOWER_PEER_CA=str(root_p / "ca.crt"),
        )
        ctx = ssl.create_default_context(cafile=str(root_p / "ca.crt"))
        ctx.load_cert_chain(str(root_p / "client.crt"), str(root_p / "client.key"))
        try:
            for nid in (1, 2, 3):
                d = root_p / str(nid)
                d.mkdir()
                nodes[nid] = subprocess.Popen(
                    [BINARY, "--groups", str(groups), "--shards-per-group", "1",
                     "--lease-ms", "400", "--word-index", "--cache-mib", "4",
                     "--bind", "127.0.0.1", str(nid), str(base), str(d)],
                    env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                )
            wait_all_groups_elected(base, nodes, groups, password=password, ssl_ctx=ctx)
            # Plaintext probe against peer Raft port must be rejected by PeerTlsBridge!
            with socket.create_connection(("127.0.0.1", base + 1), timeout=2) as bad:
                bad.sendall(b"NOT_TLS_PLAINTEXT_RAFT\r\n")
                bad.settimeout(1.0)
                try:
                    data = bad.recv(64)
                except OSError:
                    data = b""
                assert data == b"" or not data.startswith(b"+")
            time.sleep(0.1)
            # Unauthenticated command over valid client mTLS must get -NOAUTH
            noauth = raw_cmd(base + 11, "PING", ssl_ctx=ctx)
            assert noauth.startswith(b"-NOAUTH"), noauth
            # Authenticated write + lease read over TLS 1.3 client mTLS + TLS 1.3 peer mTLS
            for i in range(40):
                assert routed_cmd(base, 1, "SET", f"tls:k{i}", f"secure-v{i}",
                                  password=password, ssl_ctx=ctx)[0] == b"+OK"
            for i in range(40):
                assert routed_cmd(base, 2, "GET", f"tls:k{i}",
                                  password=password, ssl_ctx=ctx)[0] == f"secure-v{i}".encode()
            inf = parse_info(raw_cmd(base + 11, "INFO", password=password, ssl_ctx=ctx))
            assert inf.get("tls_enabled") == "1", inf
            assert inf.get("peer_tls_enabled") == "1", inf
            assert inf.get("word_index") == "1", inf
            assert inf.get("cache_mib") == "4", inf
            assert int(inf.get("peer_tls_inbound", "0")) + int(inf.get("peer_tls_outbound", "0")) >= 2, inf
            assert int(inf.get("peer_tls_rejected", "0")) >= 1, inf
            # Confirm persistent shard files exist inside group directories (1 shard/group)
            assert (root_p / "1" / "g0" / "shard_0.db").exists()
            assert (root_p / "1" / "g1" / "shard_0.db").exists()
            assert inf.get("shards_per_group") == "1", inf
            assert inf.get("storage_backend") == "file", inf
            # Verify towerctl rebalance over TLS 1.3 mTLS + AUTH!
            if CTL_BINARY:
                # Find a key currently in group 0 and rebalance it to group 1 via towerctl --tls
                k_src0 = next(f"tls:k{i}" for i in range(40)
                              if int(routed_cmd(base, 1, "TOWER.GROUP", f"tls:k{i}",
                                                password=password, ssl_ctx=ctx)[0][1:]) == 0)
                res_tls = subprocess.run(
                    [CTL_BINARY, "rebalance", "--tls", str(root_p / "ca.crt"),
                     str(root_p / "client.crt"), str(root_p / "client.key"),
                     "--password", password, "--key", k_src0, "127.0.0.1", str(base + 11), "1"],
                    check=True, capture_output=True, text=True, timeout=30,
                )
                assert "rebalanced " in res_tls.stdout and "src=0 dst=1" in res_tls.stdout, res_tls.stdout
                g_after = int(routed_cmd(base, 2, "TOWER.GROUP", k_src0, password=password, ssl_ctx=ctx)[0][1:])
                assert g_after == 1, g_after
                idx_num = int(k_src0.split("tls:k")[1])
                assert routed_cmd(base, 2, "GET", k_src0, password=password, ssl_ctx=ctx)[0] == f"secure-v{idx_num}".encode()
                print(f"towerctl rebalance (TLS 1.3 mTLS + AUTH) passed: {res_tls.stdout.strip()}", flush=True)
            # Verify live SIGKILL leader failover over inter-voter TLS 1.3 mTLS
            leaders_tls = wait_all_groups_elected(base, nodes, groups, password=password, ssl_ctx=ctx)
            kill_nid = leaders_tls[0]
            p_dead = nodes.pop(kill_nid)
            p_dead.kill()
            p_dead.wait()
            survivor = next(iter(nodes))
            new_leaders_tls = wait_all_groups_elected(base, nodes, groups, password=password, ssl_ctx=ctx)
            assert all(lid != kill_nid for lid in new_leaders_tls.values()), new_leaders_tls
            assert routed_cmd(base, survivor, "SET", "tls:after-failover", "survived",
                              password=password, ssl_ctx=ctx)[0] == b"+OK"
            assert routed_cmd(base, survivor, "GET", "tls:after-failover",
                              password=password, ssl_ctx=ctx)[0] == b"survived"
            print(
                f"native client+peer TLS 1.3 mTLS + AUTH + failover + word-index persistent storage passed "
                f"(in={inf['peer_tls_inbound']}, out={inf['peer_tls_outbound']}, rej={inf['peer_tls_rejected']})",
                flush=True,
            )
        finally:
            for p in nodes.values():
                p.kill()
                p.wait()


if __name__ == "__main__":
    test_multigroup_plain()
    test_multigroup_mtls()
