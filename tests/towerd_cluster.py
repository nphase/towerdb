#!/usr/bin/env python3
"""End-to-end 4-node cluster integration test for towerd.

Exercises:
1. Stock Redis Cluster protocol compatibility:
   CLUSTER SLOTS, CLUSTER NODES, CLUSTER INFO, CLUSTER KEYSLOT ({tag}a == {tag}b),
   CLUSTER MYID, READONLY / READWRITE replica reads, -MOVED redirects, and optional
   redis.cluster.RedisCluster client if installed.
2. Dynamic 4th data-only node join (--repl-node-id 4 without --g0-voter-id):
   automatic G0.REGISTER + ReplTransport::add_peer mesh join, G0.ADD_REPLICA,
   automatic TWRLIVE1 live-record bootstrap & G0.JOIN_ISR, G0.REBALANCE promoting
   node 4 to primary, and client following -MOVED to read/write on node 4.
3. Autonomous failover:
   SIGKILL a primary with NO manual G0.FAILOVER call; verify Group 0 leader
   automatically detects timeout + lease expiry, promotes an ISR backup, and
   clients read/write with zero lost durable writes.
4. Auto-catchup on restart:
   restart the killed node after writing new keys, verify it restores its
   WatermarkFile and auto-catches up + rejoins ISR with NO manual TOWER.REPL.CATCHUP.
"""
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def pick_ports(count):
    socks = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
            socks.append(s)
    finally:
        for s in socks:
            s.close()
    return ports


def encode_cmd(*parts):
    out = [f"*{len(parts)}\r\n".encode()]
    for p in parts:
        b = p.encode() if isinstance(p, str) else bytes(p)
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


class RespConn:
    def __init__(self, port, host="127.0.0.1", timeout=5.0):
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.buf = bytearray()

    def _read_line(self):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("EOF")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def _read_resp(self):
        line = self._read_line()
        tag = chr(line[0])
        body = line[1:].decode("utf-8", errors="replace")
        if tag in ("+", "-"):
            return tag, body
        if tag == ":":
            return ":", int(body)
        if tag == "$":
            n = int(body)
            if n < 0:
                return "$", None
            data = self._read_exact(n)
            self._read_exact(2)
            return "$", data.decode("utf-8", errors="replace")
        if tag == "*":
            n = int(body)
            if n < 0:
                return "*", None
            return "*", [self._read_resp() for _ in range(n)]
        raise RuntimeError(f"bad RESP tag: {line!r}")

    def cmd(self, *parts):
        self.sock.sendall(encode_cmd(*parts))
        return self._read_resp()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def parse_kv(text):
    out = {}
    for line in text.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def parse_topology(text):
    parts = {}
    for line in text.splitlines():
        if not line.startswith("part="):
            continue
        fields = {}
        for tok in line.split():
            if "=" in tok:
                k, v = tok.split("=", 1)
                fields[k] = v
        pid = int(fields["part"])
        pnode = int(fields["primary"].split(":")[0])
        replicas = [int(x) for x in fields["replicas"].split(",") if x]
        isr = [int(x) for x in fields["isr"].split(",") if x]
        s_lo, s_hi = [int(x) for x in fields["slots"].split("-")]
        parts[pid] = {
            "pid": pid,
            "slots": (s_lo, s_hi),
            "epoch": int(fields["epoch"]),
            "primary": pnode,
            "replicas": replicas,
            "isr": isr,
        }
    return parts


def wait_ready(port, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = RespConn(port, timeout=1.0)
            tag, val = c.cmd("PING")
            c.close()
            if tag == "+" and val == "PONG":
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"towerd on port {port} did not become ready")


def cluster_cmd(seed_ports, *args, max_redirects=12):
    """Execute a keyed command following -MOVED and retrying -TRYAGAIN."""
    target_port = seed_ports[0]
    last_res = None
    for attempt in range(max_redirects):
        try:
            c = RespConn(target_port, timeout=3.0)
            try:
                tag, val = c.cmd(*args)
            finally:
                c.close()
        except OSError:
            target_port = seed_ports[(attempt + 1) % len(seed_ports)]
            time.sleep(0.08)
            continue
        last_res = (tag, val)
        if tag == "-" and val.startswith("MOVED "):
            _, _slot, hostport = val.split()
            target_port = int(hostport.rsplit(":", 1)[1])
            continue
        if tag == "-" and val.startswith("TRYAGAIN"):
            time.sleep(0.1)
            continue
        return tag, val
    raise AssertionError(f"command {args!r} did not succeed: last={last_res!r}")


def start_cluster_node(
    binary,
    db_path,
    cport,
    rport,
    node_id,
    g0_voters_csv,
    config_path,
    voter_id=0,
    shards=3,
    g0_rf=3,
    heartbeat_ms=80,
    timeout_ms=450,
    lease_ms=350,
):
    cmd = [
        binary,
        "--file", str(db_path),
        "--port", str(cport),
        "--shards", str(shards),
        "--pages", "4096",
        "--keys", "2048",
        "--reactor",
        "--ring",
        "--config", str(config_path),
        "--repl-node-id", str(node_id),
        "--repl-listen", f"127.0.0.1:{rport}",
        "--repl-host", "127.0.0.1",
        "--cluster-mode",
        "--g0-voters", g0_voters_csv,
        "--g0-partitions", str(shards),
        "--g0-rf", str(g0_rf),
        "--slot-scheme", "crc16",
        "--auto-failover",
        "--g0-heartbeat-ms", str(heartbeat_ms),
        "--g0-timeout-ms", str(timeout_ms),
        "--g0-lease-ms", str(lease_ms),
    ]
    if voter_id > 0:
        cmd += ["--g0-voter-id", str(voter_id)]
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def stop_node(proc, kill=False):
    if proc is None or proc.poll() is not None:
        return
    if kill:
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5)
    else:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def find_key_for_partition(conn, lo, hi, prefix="frequency_caps:k"):
    for i in range(10000):
        k = f"{prefix}:{i}"
        tag, slot = conn.cmd("CLUSTER", "KEYSLOT", k)
        assert tag == ":"
        if lo <= slot <= hi:
            return k, slot
    raise RuntimeError(f"no key found in slot range {lo}-{hi}")


def run_test(binary):
    ports = pick_ports(8)
    cports = {i + 1: ports[i] for i in range(4)}
    rports = {i + 1: ports[4 + i] for i in range(4)}
    g0_voters_csv = (
        f"1=127.0.0.1:{cports[1]},"
        f"2=127.0.0.1:{cports[2]},"
        f"3=127.0.0.1:{cports[3]}"
    )

    procs = {}
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        cfg = root / "namespaces.toml"
        cfg.write_text(
            '[namespace.frequency_caps]\n'
            'durability = "durable"\n'
            'flush_interval_ms = 10\n'
            'default_ttl = "24h"\n'
        )
        try:
            # Start initial 3-node cluster (nodes 1, 2, 3 as G0 voters).
            for nid in (1, 2, 3):
                procs[nid] = start_cluster_node(
                    binary,
                    root / f"n{nid}.db",
                    cports[nid],
                    rports[nid],
                    nid,
                    g0_voters_csv,
                    cfg,
                    voter_id=nid,
                    shards=3,
                    g0_rf=3,
                )
            for nid in (1, 2, 3):
                wait_ready(cports[nid])

            # Wait for Group 0 auto-init and all 3 nodes to converge & connect peers.
            deadline = time.monotonic() + 10.0
            topo = {}
            while time.monotonic() < deadline:
                try:
                    c1 = RespConn(cports[1])
                    try:
                        tag_i, ci = c1.cmd("CLUSTER", "INFO")
                        tag_t, tt = c1.cmd("G0.TOPOLOGY")
                        tag_inf, inf = c1.cmd("INFO")
                    finally:
                        c1.close()
                    if tag_i == "$" and tag_t == "$" and tag_inf == "$":
                        ci_kv = parse_kv(ci)
                        inf_kv = parse_kv(inf)
                        topo = parse_topology(tt)
                        if (
                            ci_kv.get("cluster_state") == "ok"
                            and ci_kv.get("cluster_slots_assigned") == "16384"
                            and ci_kv.get("cluster_known_nodes") == "3"
                            and len(topo) == 3
                            and int(inf_kv.get("repl_connected_peers", "0")) >= 2
                        ):
                            break
                except OSError:
                    pass
                time.sleep(0.08)
            assert len(topo) == 3, f"cluster did not initialize: {topo}"

            # Give reactors a brief moment to reconcile initial primary roles & leases.
            time.sleep(0.25)

            # ------------------------------------------------------------------
            # 1. Stock Redis Cluster protocol checks
            # ------------------------------------------------------------------
            c1 = RespConn(cports[1])
            try:
                tag, slots = c1.cmd("CLUSTER", "SLOTS")
                assert tag == "*" and len(slots) == 3, (tag, slots)
                assert slots[0][1][0][1] == 0
                assert slots[-1][1][1][1] == 16383

                tag, nodes_txt = c1.cmd("CLUSTER", "NODES")
                assert tag == "$" and "myself,master" in nodes_txt, nodes_txt
                lines = [ln for ln in nodes_txt.splitlines() if ln.strip()]
                assert len(lines) == 3, lines

                tag, myid = c1.cmd("CLUSTER", "MYID")
                assert tag == "$" and len(myid) == 40, (tag, myid)
                assert myid in nodes_txt

                tag, ks1 = c1.cmd("CLUSTER", "KEYSLOT", "{tag}a")
                tag2, ks2 = c1.cmd("CLUSTER", "KEYSLOT", "{tag}b")
                assert tag == ":" and tag2 == ":" and ks1 == ks2, (ks1, ks2)

                # INFO exposes cluster & peer stats.
                inf = parse_kv(c1.cmd("INFO")[1])
                assert inf.get("cluster_enabled") == "1", inf
                assert inf.get("cluster_known_nodes") == "3", inf
                assert inf.get("cluster_partitions") == "3", inf
                assert int(inf.get("repl_connected_peers", "0")) >= 2, inf

                # Find keys for partition 0 (primary=node 1) and partition 1 (primary=node 2).
                p0_lo, p0_hi = topo[0]["slots"]
                p1_lo, p1_hi = topo[1]["slots"]
                p0_keys = []
                for idx in range(8):
                    k, sl = find_key_for_partition(c1, p0_lo, p0_hi, f"frequency_caps:p0:{idx}")
                    p0_keys.append((k, sl))
                p1_keys = []
                for idx in range(8):
                    k, sl = find_key_for_partition(c1, p1_lo, p1_hi, f"frequency_caps:p1:{idx}")
                    p1_keys.append((k, sl))
            finally:
                c1.close()

            # Write durable keys via cluster_cmd (following -MOVED).
            seed_ports = [cports[1], cports[2], cports[3]]
            for idx, (k, _sl) in enumerate(p0_keys):
                assert cluster_cmd(seed_ports, "SET", k, f"p0-val-{idx}") == ("+", "OK")
            for idx, (k, _sl) in enumerate(p1_keys):
                assert cluster_cmd(seed_ports, "SET", k, f"p1-val-{idx}") == ("+", "OK")

            # Verify -MOVED redirect when hitting a non-primary node directly.
            p0_primary = topo[0]["primary"]
            p0_backup = [n for n in (1, 2, 3) if n != p0_primary][0]
            cb = RespConn(cports[p0_backup])
            try:
                k0, sl0 = p0_keys[0]
                tag, err = cb.cmd("GET", k0)
                assert tag == "-" and err == f"MOVED {sl0} 127.0.0.1:{cports[p0_primary]}", (
                    tag,
                    err,
                )

                # READONLY enables local replica reads (GET, MGET, GETMETA).
                assert cb.cmd("READONLY") == ("+", "OK")
                # Wait briefly for backup apply to be visible.
                deadline = time.monotonic() + 3.0
                got = None
                while time.monotonic() < deadline:
                    got = cb.cmd("GET", k0)
                    if got == ("$", "p0-val-0"):
                        break
                    time.sleep(0.05)
                assert got == ("$", "p0-val-0"), got

                # GETMETA & MGET work in READONLY mode.
                tag_gm, gm = cb.cmd("GETMETA", k0)
                assert tag_gm == "*" and gm[0] == ("$", "p0-val-0"), (tag_gm, gm)
                tag_mg, mg = cb.cmd("MGET", k0)
                assert tag_mg == "*" and mg[0] == ("$", "p0-val-0"), (tag_mg, mg)

                # READWRITE restores -MOVED redirects.
                assert cb.cmd("READWRITE") == ("+", "OK")
                tag, err = cb.cmd("GET", k0)
                assert tag == "-" and err.startswith(f"MOVED {sl0} "), (tag, err)
            finally:
                cb.close()

            # Optional redis-py RedisCluster check if installed.
            try:
                from redis.cluster import RedisCluster

                rc = RedisCluster(host="127.0.0.1", port=cports[1], decode_responses=True)
                try:
                    rc.set("frequency_caps:redispy:{rc}", "hello-rc")
                    assert rc.get("frequency_caps:redispy:{rc}") == "hello-rc"
                    assert rc.get(p0_keys[0][0]) == "p0-val-0"
                    assert rc.get(p1_keys[0][0]) == "p1-val-0"
                finally:
                    rc.close()
                print("  redis.cluster.RedisCluster compatibility verified", flush=True)
            except ImportError:
                pass

            print("1. Stock Redis Cluster protocol checks passed", flush=True)

            # ------------------------------------------------------------------
            # 2. Dynamic 4th data-only node join + TWRLIVE1 + G0.REBALANCE
            # ------------------------------------------------------------------
            procs[4] = start_cluster_node(
                binary,
                root / "n4.db",
                cports[4],
                rports[4],
                4,
                g0_voters_csv,
                cfg,
                voter_id=0,  # data-only node, NOT a Group 0 voter
                shards=3,
                g0_rf=3,
            )
            wait_ready(cports[4])

            # Wait for node 4 to register with Group 0 and connect to peer mesh.
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                c4 = RespConn(cports[4])
                try:
                    inf4 = parse_kv(c4.cmd("INFO")[1])
                    nodes4 = c4.cmd("CLUSTER", "NODES")[1]
                finally:
                    c4.close()
                if (
                    inf4.get("cluster_known_nodes") == "4"
                    and int(inf4.get("repl_connected_peers", "0")) >= 3
                    and "myself,master" in nodes4
                ):
                    break
                time.sleep(0.08)
            assert inf4.get("cluster_known_nodes") == "4", inf4
            assert "myself,master" in nodes4, f"unassigned node 4 should emit master: {nodes4}"

            # Send G0.ADD_REPLICA 0 4 via node 4 (tests transparent G0.* forwarding!).
            c4 = RespConn(cports[4])
            try:
                assert c4.cmd("G0.ADD_REPLICA", "0", "4") == ("+", "OK")
            finally:
                c4.close()

            # Wait for automatic TWRLIVE1 live-record bootstrap & automatic G0.JOIN_ISR!
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                c1 = RespConn(cports[1])
                try:
                    topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
                finally:
                    c1.close()
                if 4 in topo[0]["isr"]:
                    break
                time.sleep(0.08)
            assert 4 in topo[0]["isr"], f"node 4 did not auto-join ISR via TWRLIVE1: {topo[0]}"

            # Verify node 4 received all partition 0 keys via TWRLIVE1 (using READONLY).
            c4 = RespConn(cports[4])
            try:
                assert c4.cmd("READONLY") == ("+", "OK")
                for idx, (k, _sl) in enumerate(p0_keys):
                    assert c4.cmd("GET", k) == ("$", f"p0-val-{idx}")
            finally:
                c4.close()

            # Promote node 4 to primary of partition 0 via G0.REBALANCE.
            c4 = RespConn(cports[4])
            try:
                tag, new_ep = c4.cmd("G0.REBALANCE", "0", "4", "0")
                assert tag == ":" and new_ep > topo[0]["epoch"], (tag, new_ep)
            finally:
                c4.close()

            # Wait for node 4 to become primary and serve reads/writes; old primary returns -MOVED!
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                c1 = RespConn(cports[1])
                try:
                    tag, err = c1.cmd("GET", p0_keys[0][0])
                finally:
                    c1.close()
                if tag == "-" and err == f"MOVED {p0_keys[0][1]} 127.0.0.1:{cports[4]}":
                    break
                time.sleep(0.05)
            assert tag == "-" and err == f"MOVED {p0_keys[0][1]} 127.0.0.1:{cports[4]}", (tag, err)

            all_ports = [cports[1], cports[2], cports[3], cports[4]]
            for idx, (k, _sl) in enumerate(p0_keys):
                assert cluster_cmd(all_ports, "GET", k) == ("$", f"p0-val-{idx}")
            assert cluster_cmd(all_ports, "SET", p0_keys[0][0], "p0-val-0-on-n4") == ("+", "OK")
            assert cluster_cmd(all_ports, "GET", p0_keys[0][0]) == ("$", "p0-val-0-on-n4")

            print("2. Dynamic 4th data-only node join + TWRLIVE1 + G0.REBALANCE passed", flush=True)

            # ------------------------------------------------------------------
            # 3. Autonomous failover (SIGKILL primary of partition 1, NO manual G0.FAILOVER)
            # ------------------------------------------------------------------
            c1 = RespConn(cports[1])
            try:
                topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
            finally:
                c1.close()
            p1_old_primary = topo[1]["primary"]
            assert p1_old_primary != 1, f"expected partition 1 primary != G0 leader 1: {topo[1]}"

            # Write one more durable key right before SIGKILL.
            assert cluster_cmd(all_ports, "SET", p1_keys[0][0], "p1-pre-kill") == ("+", "OK")

            # SIGKILL the primary of partition 1!
            stop_node(procs.pop(p1_old_primary), kill=True)

            # Wait for autonomous failover (no manual G0.FAILOVER!).
            deadline = time.monotonic() + 8.0
            p1_new_primary = p1_old_primary
            while time.monotonic() < deadline:
                c1 = RespConn(cports[1])
                try:
                    topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
                finally:
                    c1.close()
                if topo[1]["primary"] != p1_old_primary:
                    p1_new_primary = topo[1]["primary"]
                    break
                time.sleep(0.08)
            assert p1_new_primary != p1_old_primary, f"autonomous failover did not happen: {topo[1]}"
            assert p1_old_primary not in topo[1]["isr"], f"dead primary still in ISR: {topo[1]}"

            # Verify zero lost durable writes and clients resume writing/reading on new primary!
            alive_ports = [cports[n] for n in (1, 2, 3, 4) if n != p1_old_primary]
            assert cluster_cmd(alive_ports, "GET", p1_keys[0][0]) == ("$", "p1-pre-kill")
            for idx in range(1, len(p1_keys)):
                assert cluster_cmd(alive_ports, "GET", p1_keys[idx][0]) == ("$", f"p1-val-{idx}")

            # Write new durable keys while killed node is down.
            for idx in range(4):
                assert cluster_cmd(alive_ports, "SET", p1_keys[idx][0], f"p1-after-fo-{idx}") == (
                    "+",
                    "OK",
                )
            for idx in range(4):
                assert cluster_cmd(alive_ports, "GET", p1_keys[idx][0]) == (
                    "$",
                    f"p1-after-fo-{idx}",
                )

            print(
                f"3. Autonomous failover passed (part 1: node {p1_old_primary} -> node {p1_new_primary})",
                flush=True,
            )

            # ------------------------------------------------------------------
            # 4. Auto-catchup on restart (WatermarkFile restore, NO manual TOWER.REPL.CATCHUP)
            # ------------------------------------------------------------------
            procs[p1_old_primary] = start_cluster_node(
                binary,
                root / f"n{p1_old_primary}.db",
                cports[p1_old_primary],
                rports[p1_old_primary],
                p1_old_primary,
                g0_voters_csv,
                cfg,
                voter_id=p1_old_primary,
                shards=3,
                g0_rf=3,
            )
            wait_ready(cports[p1_old_primary])

            # Verify restarted node automatically restores WatermarkFile, catches up, and rejoins ISR!
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                c1 = RespConn(cports[1])
                try:
                    topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
                finally:
                    c1.close()
                if p1_old_primary in topo[1]["isr"]:
                    break
                time.sleep(0.08)
            assert p1_old_primary in topo[1]["isr"], (
                f"restarted node {p1_old_primary} did not auto-catchup & rejoin ISR: {topo[1]}"
            )

            # Verify restarted node actually has the new post-failover keys locally via READONLY!
            cr = RespConn(cports[p1_old_primary])
            try:
                assert cr.cmd("READONLY") == ("+", "OK")
                for idx in range(4):
                    assert cr.cmd("GET", p1_keys[idx][0]) == ("$", f"p1-after-fo-{idx}")
            finally:
                cr.close()

            print(
                f"4. Auto-catchup on restart passed (node {p1_old_primary} rejoined ISR automatically)",
                flush=True,
            )
        finally:
            for p in procs.values():
                stop_node(p)


if __name__ == "__main__":
    run_test(sys.argv[1])
