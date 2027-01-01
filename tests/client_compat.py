#!/usr/bin/env python3
"""Gate #4: Multi-Client Redis Cluster Compatibility Test Suite.

Launches a live 3-node `towerd --cluster-mode` cluster and verifies full Redis Cluster
protocol & AdTech command compatibility:
  1. `COMMAND`, `COMMAND COUNT`, `COMMAND DOCS`
  2. `CLUSTER SLOTS`, `CLUSTER NODES`, `CLUSTER INFO`, `CLUSTER KEYSLOT`, `CLUSTER MYID`
  3. `PING`, `SET`, `GET`, `DEL`, `MSET`, `MGET`, `EXPIRE`, `PTTL` (including hash-tag
     co-location and `-CROSSSLOT` rejection)
  4. AdTech primitives: `GETMETA`, `CAS`, `INCRLIMIT`, `TOUCHTTL`
  5. `READONLY` / `READWRITE` replica reads and `-MOVED` redirects on non-primary nodes
  6. `ASKING` / `-ASK` redirection during live slot migration (`G0.SET_MIGRATING` / `G0.CLEAR_MIGRATING`)
  7. Optional `redis-py` (`redis.cluster.RedisCluster`) end-to-end client verification when installed.
"""

from __future__ import annotations

import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def pick_ports(count: int) -> list[int]:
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


def encode_cmd(*parts) -> bytes:
    out = [f"*{len(parts)}\r\n".encode()]
    for p in parts:
        b = p.encode("utf-8") if isinstance(p, str) else bytes(p)
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


class RespConn:
    def __init__(self, port: int, host: str = "127.0.0.1", timeout: float = 5.0):
        self.host = host
        self.port = port
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock.settimeout(timeout)
        self.buf = bytearray()

    def _read_line(self) -> bytes:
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

    def _read_exact(self, n: int) -> bytes:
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

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def parse_kv(text: str) -> dict[str, str]:
    out = {}
    for line in text.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def parse_topology(text: str) -> dict[int, dict]:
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


def wait_ready(port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = RespConn(port, timeout=1.0)
            try:
                tag, val = c.cmd("PING")
                if tag == "+" and val == "PONG":
                    return
            finally:
                c.close()
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"towerd on port {port} did not become ready")


def find_key_in_range(conn: RespConn, lo: int, hi: int, prefix: str = "fc:k") -> tuple[str, int]:
    for i in range(50000):
        k = f"{prefix}:{i}"
        tag, slot = conn.cmd("CLUSTER", "KEYSLOT", k)
        assert tag == ":", (tag, slot)
        if lo <= slot <= hi:
            return k, slot
    raise RuntimeError(f"no key found in slot range {lo}..{hi}")


def start_node(
    binary: str,
    db_path: Path,
    cport: int,
    rport: int,
    node_id: int,
    g0_voters_csv: str,
    cfg_path: Path,
) -> subprocess.Popen:
    cmd = [
        binary,
        "--file", str(db_path),
        "--port", str(cport),
        "--shards", "3",
        "--pages", "4096",
        "--keys", "2048",
        "--reactor",
        "--ring",
        "--config", str(cfg_path),
        "--repl-node-id", str(node_id),
        "--repl-listen", f"127.0.0.1:{rport}",
        "--repl-host", "127.0.0.1",
        "--cluster-mode",
        "--g0-voters", g0_voters_csv,
        "--g0-voter-id", str(node_id),
        "--g0-partitions", "3",
        "--g0-rf", "3",
        "--slot-scheme", "crc16",
        "--auto-failover",
        "--g0-heartbeat-ms", "80",
        "--g0-timeout-ms", "450",
        "--g0-lease-ms", "350",
    ]
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def stop_node(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def run_suite(binary: str) -> None:
    ports = pick_ports(6)
    cports = {1: ports[0], 2: ports[1], 3: ports[2]}
    rports = {1: ports[3], 2: ports[4], 3: ports[5]}
    g0_voters_csv = (
        f"1=127.0.0.1:{cports[1]},"
        f"2=127.0.0.1:{cports[2]},"
        f"3=127.0.0.1:{cports[3]}"
    )

    procs: dict[int, subprocess.Popen] = {}
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        cfg = root / "namespaces.toml"
        cfg.write_text(
            '[namespace.fc]\n'
            'durability = "durable"\n'
            'flush_interval_ms = 10\n'
            'default_ttl = "24h"\n'
        )
        try:
            for nid in (1, 2, 3):
                procs[nid] = start_node(
                    binary, root / f"n{nid}.db", cports[nid], rports[nid], nid, g0_voters_csv, cfg
                )
            for nid in (1, 2, 3):
                wait_ready(cports[nid])

            # Wait for Group 0 convergence & full peer mesh.
            deadline = time.monotonic() + 10.0
            topo = {}
            while time.monotonic() < deadline:
                try:
                    c1 = RespConn(cports[1])
                    try:
                        ti, ci = c1.cmd("CLUSTER", "INFO")
                        tt, topotxt = c1.cmd("G0.TOPOLOGY")
                        tinf, inftxt = c1.cmd("INFO")
                    finally:
                        c1.close()
                    if ti == "$" and tt == "$" and tinf == "$":
                        ci_kv = parse_kv(ci)
                        inf_kv = parse_kv(inftxt)
                        topo = parse_topology(topotxt)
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
            assert len(topo) == 3, f"cluster failed to converge: {topo}"
            time.sleep(0.25)

            c1 = RespConn(cports[1])
            try:
                # 1. COMMAND / COMMAND COUNT / COMMAND DOCS
                tag, cmds = c1.cmd("COMMAND")
                assert tag == "*" and len(cmds) >= 20, (tag, len(cmds) if cmds else 0)
                names = {row[1][0][1] for row in cmds}
                for req in ("get", "set", "del", "mset", "mget", "expire", "pttl",
                            "getmeta", "cas", "incrlimit", "touchttl", "cluster",
                            "readonly", "readwrite", "ping", "command"):
                    assert req in names, f"COMMAND missing {req!r}"
                tag, cnt = c1.cmd("COMMAND", "COUNT")
                assert tag == ":" and cnt == len(cmds), (tag, cnt, len(cmds))
                tag, docs = c1.cmd("COMMAND", "DOCS")
                assert tag == "*", (tag, docs)
                print("1. COMMAND / COUNT / DOCS verified", flush=True)

                # 2. CLUSTER SLOTS / NODES / INFO / KEYSLOT / MYID + PING
                assert c1.cmd("PING") == ("+", "PONG")
                assert c1.cmd("PING", "hello") == ("$", "hello")

                tag, slots = c1.cmd("CLUSTER", "SLOTS")
                assert tag == "*" and len(slots) == 3, (tag, slots)
                assert slots[0][1][0][1] == 0 and slots[-1][1][1][1] == 16383

                tag, nodes_txt = c1.cmd("CLUSTER", "NODES")
                assert tag == "$" and "myself,master" in nodes_txt
                assert len([ln for ln in nodes_txt.splitlines() if ln.strip()]) == 3

                tag, info_txt = c1.cmd("CLUSTER", "INFO")
                assert tag == "$"
                cinfo = parse_kv(info_txt)
                assert cinfo.get("cluster_state") == "ok"
                assert cinfo.get("cluster_slots_assigned") == "16384"

                tag, myid = c1.cmd("CLUSTER", "MYID")
                assert tag == "$" and len(myid) == 40 and myid in nodes_txt

                t_a, s_a = c1.cmd("CLUSTER", "KEYSLOT", "fc:{u1}:a")
                t_b, s_b = c1.cmd("CLUSTER", "KEYSLOT", "fc:{u1}:b")
                assert t_a == ":" and t_b == ":" and s_a == s_b, (s_a, s_b)
                print("2. CLUSTER SLOTS/NODES/INFO/KEYSLOT/MYID + PING verified", flush=True)

                # Pick partition 0 primary & a replica node for routing tests.
                p0 = topo[0]
                p0_primary = p0["primary"]
                p0_replica = next(n for n in p0["replicas"] if n != p0_primary)
                p0_lo, p0_hi = p0["slots"]
                k0, slot0 = find_key_in_range(c1, p0_lo, p0_hi, "fc:base")
                p1 = topo[1]
                k1, _ = find_key_in_range(c1, p1["slots"][0], p1["slots"][1], "fc:other")

                # Find a hash-tag that hashes into partition 0 for MSET/MGET.
                tag_k1, tag_k2 = "", ""
                for i in range(10000):
                    cand = f"fc:{{batch{i}}}:a"
                    _, sl = c1.cmd("CLUSTER", "KEYSLOT", cand)
                    if p0_lo <= sl <= p0_hi:
                        tag_k1 = cand
                        tag_k2 = f"fc:{{batch{i}}}:b"
                        break
                assert tag_k1 and tag_k2
            finally:
                c1.close()

            # 3. Core KV commands: SET / GET / DEL / MSET / MGET / EXPIRE / PTTL + CROSSSLOT
            cp0 = RespConn(cports[p0_primary])
            try:
                assert cp0.cmd("SET", k0, "v1") == ("+", "OK")
                assert cp0.cmd("GET", k0) == ("$", "v1")

                assert cp0.cmd("EXPIRE", k0, "30") == (":", 1)
                tag, pttl = cp0.cmd("PTTL", k0)
                assert tag == ":" and 1000 < pttl <= 30000, (tag, pttl)

                assert cp0.cmd("MSET", tag_k1, "va", tag_k2, "vb") == ("+", "OK")
                tag, vals = cp0.cmd("MGET", tag_k1, tag_k2, f"{tag_k1}:missing")
                assert tag == "*" and [v[1] for v in vals] == ["va", "vb", None], (tag, vals)

                # Cross-slot MGET must return -CROSSSLOT.
                tag, err = cp0.cmd("MGET", k0, k1)
                assert tag == "-" and err.startswith("CROSSSLOT"), (tag, err)

                assert cp0.cmd("DEL", tag_k1) == (":", 1)
                assert cp0.cmd("GET", tag_k1) == ("$", None)
                print("3. SET/GET/DEL/MSET/MGET/EXPIRE/PTTL + CROSSSLOT verified", flush=True)

                # 4. AdTech primitives: GETMETA / CAS / INCRLIMIT / TOUCHTTL
                tag, meta = cp0.cmd("GETMETA", k0)
                assert (
                    tag == "*"
                    and len(meta) == 4
                    and meta[0] == ("$", "v1")
                    and meta[3] == (":", 2)
                ), (tag, meta)
                ver0 = meta[2][1]
                assert ver0 and ver0 != "0"

                # CAS mismatch returns [0, current_ver]
                tag, cas_miss = cp0.cmd("CAS", k0, "999999999", "wrong")
                assert tag == "*" and cas_miss[0] == (":", 0) and cas_miss[1] == ("$", ver0), cas_miss

                # CAS match updates value and advances version
                tag, cas_ok = cp0.cmd("CAS", k0, ver0, "v2")
                assert tag == "*" and cas_ok[0] == (":", 1) and cas_ok[1][1] != ver0, cas_ok
                assert cp0.cmd("GET", k0) == ("$", "v2")

                # TOUCHTTL updates TTL without changing payload
                assert cp0.cmd("TOUCHTTL", k0, "PX", "45000") == (":", 1)
                tag, pttl2 = cp0.cmd("PTTL", k0)
                assert tag == ":" and 35000 < pttl2 <= 45000, (tag, pttl2)
                assert cp0.cmd("GET", k0) == ("$", "v2")

                # INCRLIMIT enforces cap atomically
                fc_key, _ = find_key_in_range(cp0, p0_lo, p0_hi, "fc:cap")
                tag, inc1 = cp0.cmd("INCRLIMIT", fc_key, "3", "5", "EX", "60")
                assert tag == "*" and [x[1] for x in inc1] == [1, 3, 2], inc1
                tag, inc2 = cp0.cmd("INCRLIMIT", fc_key, "3", "5")
                assert tag == "*" and [x[1] for x in inc2] == [0, 3, 2], inc2
                tag, inc3 = cp0.cmd("INCRLIMIT", fc_key, "2", "5")
                assert tag == "*" and [x[1] for x in inc3] == [1, 5, 0], inc3
                print("4. GETMETA / CAS / INCRLIMIT / TOUCHTTL verified", flush=True)
            finally:
                cp0.close()

            # 5. -MOVED redirect & READONLY / READWRITE on replica node
            cr = RespConn(cports[p0_replica])
            try:
                # Without READONLY, reading p0's key on replica returns -MOVED <slot> 127.0.0.1:<p0_primary_port>
                tag, moved = cr.cmd("GET", k0)
                assert tag == "-" and moved.startswith(f"MOVED {slot0} 127.0.0.1:{cports[p0_primary]}"), (
                    tag, moved
                )

                # Enable READONLY -> replica serves GET & GETMETA locally
                assert cr.cmd("READONLY") == ("+", "OK")
                # Wait briefly for durable replication to be visible on replica.
                got = None
                for _ in range(50):
                    t, v = cr.cmd("GET", k0)
                    if t == "$" and v == "v2":
                        got = v
                        break
                    time.sleep(0.05)
                assert got == "v2", f"replica READONLY GET did not observe v2 (got {got!r})"

                # Writes on replica still return -MOVED even in READONLY mode.
                tag, w_moved = cr.cmd("SET", k0, "should_redirect")
                assert tag == "-" and w_moved.startswith(f"MOVED {slot0} "), (tag, w_moved)

                # READWRITE restores -MOVED for reads.
                assert cr.cmd("READWRITE") == ("+", "OK")
                tag, moved2 = cr.cmd("GET", k0)
                assert tag == "-" and moved2.startswith(f"MOVED {slot0} "), (tag, moved2)
                print("5. -MOVED + READONLY / READWRITE verified", flush=True)
            finally:
                cr.close()

            # 6. ASKING / -ASK during slot migration
            p1_primary = topo[1]["primary"]
            # Find G0 leader to submit G0.SET_MIGRATING / G0.CLEAR_MIGRATING.
            g0_leader_port = cports[1]
            for nid in (1, 2, 3):
                c = RespConn(cports[nid])
                try:
                    t, st = c.cmd("G0.STATUS")
                    if t == "$":
                        kv = parse_kv(st)
                        if kv.get("is_leader") == "1" or kv.get("role") == "leader":
                            g0_leader_port = cports[nid]
                            break
                finally:
                    c.close()

            gl = RespConn(g0_leader_port)
            cp0_ask = RespConn(cports[p0_primary])
            try:
                tag, ok = gl.cmd("G0.SET_MIGRATING", str(slot0), "1")
                assert tag == "+" and ok == "OK", (tag, ok)

                # Wait for p0_primary to receive updated G0 snapshot with migrating_slots.
                got_ask = ""
                for _ in range(50):
                    t, v = cp0_ask.cmd("GET", k0)
                    if t == "-" and v.startswith(f"ASK {slot0} "):
                        got_ask = v
                        break
                    time.sleep(0.05)
                assert got_ask.startswith(f"ASK {slot0} 127.0.0.1:{cports[p1_primary]}"), (
                    f"expected -ASK to p1_primary ({cports[p1_primary]}), got {got_ask!r}"
                )

                # Issuing ASKING allows the next single command on the migrating slot to proceed.
                assert cp0_ask.cmd("ASKING") == ("+", "OK")
                assert cp0_ask.cmd("GET", k0) == ("$", "v2")

                # ASKING is one-shot: subsequent command without ASKING gets -ASK again.
                t, v = cp0_ask.cmd("GET", k0)
                assert t == "-" and v.startswith(f"ASK {slot0} "), (t, v)

                # Clear migration -> normal access resumes.
                assert gl.cmd("G0.CLEAR_MIGRATING", str(slot0)) == ("+", "OK")
                resumed = False
                for _ in range(50):
                    if cp0_ask.cmd("GET", k0) == ("$", "v2"):
                        resumed = True
                        break
                    time.sleep(0.05)
                assert resumed, "slot did not resume normal serving after G0.CLEAR_MIGRATING"
                print("6. ASKING / -ASK migration protocol verified", flush=True)
            finally:
                cp0_ask.close()
                gl.close()

            # 7. Optional redis-py RedisCluster verification when installed
            try:
                from redis.cluster import RedisCluster  # type: ignore

                rc = RedisCluster(host="127.0.0.1", port=cports[1], decode_responses=True)
                try:
                    assert rc.ping() is True
                    for i in range(12):
                        rc.set(f"fc:rc:{i}", f"val-{i}")
                    for i in range(12):
                        assert rc.get(f"fc:rc:{i}") == f"val-{i}"
                    rc.mset({"fc:{rcm}:1": "a", "fc:{rcm}:2": "b"})
                    assert rc.mget(["fc:{rcm}:1", "fc:{rcm}:2"]) == ["a", "b"]
                    assert rc.execute_command("INCRLIMIT", "fc:rc:cap", "2", "5") == [1, 2, 3]
                finally:
                    rc.close()
                print("7. redis-py RedisCluster client verified", flush=True)
            except ImportError:
                print("7. redis-py not installed (skipped optional RedisCluster check)", flush=True)

            print("PASS: client_compat suite passed", flush=True)
        finally:
            for p in procs.values():
                stop_node(p)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print(f"usage: {sys.argv[0]} <path-to-towerd>", file=sys.stderr)
        sys.exit(2)
    run_suite(sys.argv[1])
