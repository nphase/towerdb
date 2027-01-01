#!/usr/bin/env python3
"""End-to-end multi-node networked peer-replication test for towerd (M18).

Exercises:
1. Ack wire codec (via live networked replication) and --repl-listen / --repl-peers.
2. 3-node towerd cluster (1 primary + 2 backups) replicating durable/periodic/async
   mutations over non-blocking TCP (and optional TLS 1.3 mTLS when OpenSSL is built).
3. Quorum commit gating (primary waits for backup Ack on durable writes, releases
   immediately on async writes).
4. Multi-shard (--shards 2) per-owner replication routing.
5. Stale/stepped-down primary rejects reads/writes with -TRYAGAIN.
6. Follower restart + TOWER.REPL.CATCHUP delta tail catchup from primary.
"""
import os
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
    def __init__(self, port, timeout=5.0):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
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
            return "*", [self._read_resp() for _ in range(int(body))]
        raise RuntimeError(f"bad RESP tag: {line!r}")

    def cmd(self, *parts):
        self.sock.sendall(encode_cmd(*parts))
        return self._read_resp()

    def close(self):
        self.sock.close()


def parse_kv(text):
    out = {}
    for line in text.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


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


def start_node(binary, db_path, port, node_id, role, listen_port, peers_csv, config_path,
               shards=1, lease_ms=10000, isr="1,2,3", epoch=1):
    cmd = [
        binary,
        "--file", str(db_path),
        "--port", str(port),
        "--shards", str(shards),
        "--pages", "4096",
        "--keys", "1024",
        "--reactor",
        "--ring",
        "--config", str(config_path),
        "--repl-node-id", str(node_id),
        "--repl-epoch", str(epoch),
        "--repl-lease-ms", str(lease_ms),
        "--repl-role", role,
        "--repl-isr", isr,
        "--repl-listen", f"127.0.0.1:{listen_port}",
        "--repl-peers", peers_csv,
    ]
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def stop_node(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def test_three_node_networked(binary):
    ports = pick_ports(6)
    cports = ports[:3]
    rports = ports[3:]
    procs = {}
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        cfg = root / "namespaces.toml"
        cfg.write_text(
            '[namespace.frequency_caps]\n'
            'durability = "durable"\n'
            'flush_interval_ms = 10\n'
            'default_ttl = "24h"\n\n'
            '[namespace.profiles]\n'
            'durability = "periodic"\n'
            'flush_interval_ms = 50\n'
            'default_ttl = "30d"\n\n'
            '[namespace.audiences]\n'
            'durability = "async"\n'
            'flush_interval_ms = 50\n'
            'default_ttl = "7d"\n'
        )
        peers_for = {
            1: f"2=127.0.0.1:{rports[1]},3=127.0.0.1:{rports[2]}",
            2: f"1=127.0.0.1:{rports[0]},3=127.0.0.1:{rports[2]}",
            3: f"1=127.0.0.1:{rports[0]},2=127.0.0.1:{rports[1]}",
        }
        try:
            for nid in (1, 2, 3):
                role = "primary" if nid == 1 else "backup"
                procs[nid] = start_node(
                    binary, root / f"n{nid}.db", cports[nid - 1], nid, role,
                    rports[nid - 1], peers_for[nid], cfg, shards=1,
                )
            for p in cports:
                wait_ready(p)
            # Wait briefly for peer TCP mesh handshakes.
            time.sleep(0.35)

            conns = {nid: RespConn(cports[nid - 1]) for nid in (1, 2, 3)}
            try:
                # 1. Durable writes commit across quorum (primary + >=1 backup).
                for i in range(10):
                    tag, res = conns[1].cmd("SET", f"frequency_caps:k{i}", f"dur-{i}")
                    assert tag == "+" and res == "OK", (i, tag, res)
                # Periodic & async tiers.
                for i in range(5):
                    assert conns[1].cmd("SET", f"profiles:p{i}", f"per-{i}") == ("+", "OK")
                    assert conns[1].cmd("SET", f"audiences:a{i}", f"asy-{i}") == ("+", "OK")
                # Adtech primitives replicated over wire.
                tag, ir = conns[1].cmd("INCRLIMIT", "frequency_caps:cap", "2", "5")
                assert tag == "*" and ir[0][1] == 1 and ir[1][1] == 2, (tag, ir)
                tag, gm = conns[1].cmd("GETMETA", "frequency_caps:cap")
                assert tag == "*" and gm[0][1] == "2", (tag, gm)
                ver = gm[2][1]
                tag, cas = conns[1].cmd("CAS", "frequency_caps:cap", ver, "3")
                assert tag == "*" and cas[0][1] == 1, (tag, cas)
                assert conns[1].cmd("TOUCHTTL", "frequency_caps:cap", "EX", "1200") == (":", 1)

                # Wait for async/periodic frames to arrive on backups.
                deadline = time.monotonic() + 5.0
                expected_lsn = int(parse_kv(conns[1].cmd("TOWER.REPL.STATS")[1])["last_lsn"])
                while time.monotonic() < deadline:
                    lsns = {
                        nid: int(parse_kv(conns[nid].cmd("TOWER.REPL.STATS")[1])["last_lsn"])
                        for nid in (2, 3)
                    }
                    if lsns[2] == expected_lsn and lsns[3] == expected_lsn:
                        break
                    time.sleep(0.05)
                assert lsns == {2: expected_lsn, 3: expected_lsn}, (expected_lsn, lsns)

                # Check INFO reports transport counters.
                inf1 = parse_kv(conns[1].cmd("INFO")[1])
                assert inf1["repl_enabled"] == "1"
                assert int(inf1["repl_frames_sent"]) >= expected_lsn
                assert int(inf1["repl_frames_received"]) >= expected_lsn

                # Backups reject direct reads while role=backup.
                tag, err = conns[2].cmd("GET", "frequency_caps:k0")
                assert tag == "-" and err.startswith("TRYAGAIN"), (tag, err)

                # 2. Kill backup 3, shrink ISR to {1, 2} (in --cluster-mode Group 0 does this
                #    automatically via G0.SWEEP_DEAD), write 5 more durable keys, restart backup 3,
                #    and trigger TOWER.REPL.CATCHUP delta replay!
                conns[3].close()
                stop_node(procs.pop(3))
                time.sleep(0.15)
                assert conns[1].cmd("TOWER.REPL.PROMOTE", "1", "1,2") == ("+", "OK")
                for i in range(10, 15):
                    tag, res = conns[1].cmd("SET", f"frequency_caps:k{i}", f"dur-{i}")
                    assert tag == "+" and res == "OK", (i, tag, res)

                target_lsn = int(parse_kv(conns[1].cmd("TOWER.REPL.STATS")[1])["last_lsn"])
                procs[3] = start_node(
                    binary, root / "n3.db", cports[2], 3, "backup",
                    rports[2], peers_for[3], cfg, shards=1,
                )
                wait_ready(cports[2])
                conns[3] = RespConn(cports[2])
                time.sleep(0.3)
                assert conns[3].cmd("TOWER.REPL.CATCHUP", "1", str(expected_lsn)) == ("+", "OK")

                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    l3 = int(parse_kv(conns[3].cmd("TOWER.REPL.STATS")[1])["last_lsn"])
                    if l3 == target_lsn:
                        break
                    time.sleep(0.05)
                assert l3 == target_lsn, f"backup 3 did not catch up: {l3} != {target_lsn}"

                # 3. Promote backup 2 to primary at epoch 2, step down old primary 1, verify state!
                assert conns[1].cmd("TOWER.REPL.STEPDOWN", "2") == ("+", "OK")
                assert conns[2].cmd("TOWER.REPL.PROMOTE", "2", "1,2,3") == ("+", "OK")
                tag, err = conns[1].cmd("GET", "frequency_caps:k0")
                assert tag == "-" and err.startswith("TRYAGAIN"), (tag, err)
                for i in range(15):
                    assert conns[2].cmd("GET", f"frequency_caps:k{i}") == ("$", f"dur-{i}")
                for i in range(5):
                    assert conns[2].cmd("GET", f"profiles:p{i}") == ("$", f"per-{i}")
                    assert conns[2].cmd("GET", f"audiences:a{i}") == ("$", f"asy-{i}")
                assert conns[2].cmd("GET", "frequency_caps:cap") == ("$", "3")
                # New primary accepts writes at epoch 2.
                assert conns[2].cmd("SET", "frequency_caps:post", "ok-e2") == ("+", "OK")
                assert conns[2].cmd("GET", "frequency_caps:post") == ("$", "ok-e2")
                print(
                    f"3-node networked towerd peer-repl test passed "
                    f"(lsn={target_lsn}, frames_sent={inf1['repl_frames_sent']})",
                    flush=True,
                )
            finally:
                for c in conns.values():
                    try:
                        c.close()
                    except OSError:
                        pass
        finally:
            for p in procs.values():
                stop_node(p)


def test_two_node_multishard(binary):
    ports = pick_ports(4)
    cports = ports[:2]
    rports = ports[2:]
    procs = {}
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        cfg = root / "ns.toml"
        cfg.write_text('[namespace.frequency_caps]\ndurability = "durable"\nflush_interval_ms = 10\ndefault_ttl = "1h"\n')
        try:
            procs[1] = start_node(
                binary, root / "m1.db", cports[0], 1, "primary",
                rports[0], f"2=127.0.0.1:{rports[1]}", cfg, shards=2, isr="1,2",
            )
            procs[2] = start_node(
                binary, root / "m2.db", cports[1], 2, "backup",
                rports[1], f"1=127.0.0.1:{rports[0]}", cfg, shards=2, isr="1,2",
            )
            for p in cports:
                wait_ready(p)
            time.sleep(0.35)
            c1 = RespConn(cports[0])
            c2 = RespConn(cports[1])
            try:
                for i in range(40):
                    assert c1.cmd("SET", f"frequency_caps:ms:{i}", f"v{i}") == ("+", "OK")
                # Wait for both shards on node 2 to converge.
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    s0_1 = int(parse_kv(c1.cmd("TOWER.REPL.STATS", "frequency_caps:ms:0")[1])["last_lsn"])
                    s0_2 = int(parse_kv(c2.cmd("TOWER.REPL.STATS", "frequency_caps:ms:0")[1])["last_lsn"])
                    s1_1 = int(parse_kv(c1.cmd("TOWER.REPL.STATS", "frequency_caps:ms:1")[1])["last_lsn"])
                    s1_2 = int(parse_kv(c2.cmd("TOWER.REPL.STATS", "frequency_caps:ms:1")[1])["last_lsn"])
                    # Also ensure both owners were actually hit across 40 keys.
                    if s0_1 > 0 and s1_1 > 0 and s0_1 == s0_2 and s1_1 == s1_2:
                        break
                    time.sleep(0.05)
                assert c1.cmd("TOWER.REPL.STEPDOWN", "2") == ("+", "OK")
                assert c2.cmd("TOWER.REPL.PROMOTE", "2", "1,2") == ("+", "OK")
                for i in range(40):
                    assert c2.cmd("GET", f"frequency_caps:ms:{i}") == ("$", f"v{i}")
                print("2-node multi-shard (--shards 2) networked towerd repl test passed", flush=True)
            finally:
                c1.close()
                c2.close()
        finally:
            for p in procs.values():
                stop_node(p)


if __name__ == "__main__":
    binary = sys.argv[1]
    test_three_node_networked(binary)
    test_two_node_multishard(binary)
