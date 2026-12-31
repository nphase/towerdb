#!/usr/bin/env python3
"""Integration test for graceful SIGTERM primary leadership handoff in towerd.

Verifies:
1. With intentionally long failover timeouts (heartbeat_timeout_ms=2000,
   lease_ms=1500), sending SIGTERM to a primary node hands off leadership to an
   ISR backup in < 1000 ms via G0.REBALANCE.
2. Zero lost acknowledged durable writes across continuous background traffic,
   SIGTERM shutdown, and node restart.
3. Clean process exit (returncode == 0).
"""
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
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


def cluster_cmd(seed_ports, *args, max_redirects=20):
    """Execute a keyed command following -MOVED and retrying -TRYAGAIN."""
    target_port = seed_ports[0]
    last_res = None
    for attempt in range(max_redirects):
        try:
            c = RespConn(target_port, timeout=2.0)
            try:
                tag, val = c.cmd(*args)
            finally:
                c.close()
        except OSError:
            target_port = seed_ports[(attempt + 1) % len(seed_ports)]
            time.sleep(0.05)
            continue
        last_res = (tag, val)
        if tag == "-" and val.startswith("MOVED "):
            _, _slot, hostport = val.split()
            target_port = int(hostport.rsplit(":", 1)[1])
            continue
        if tag == "-" and val.startswith("TRYAGAIN"):
            target_port = seed_ports[(attempt + 1) % len(seed_ports)]
            time.sleep(0.05)
            continue
        return tag, val
    raise AssertionError(f"command {args!r} did not succeed: last={last_res!r}")


def find_key_for_partition(conn, lo, hi, prefix):
    for i in range(10000):
        k = f"{prefix}:{i}"
        tag, slot = conn.cmd("CLUSTER", "KEYSLOT", k)
        assert tag == ":"
        if lo <= slot <= hi:
            return k, slot
    raise RuntimeError(f"no key found in slot range {lo}-{hi}")


def start_cluster_node(
    binary,
    db_path,
    cport,
    rport,
    node_id,
    g0_voters_csv,
    config_path,
    voter_id,
    shards=3,
    g0_rf=3,
    heartbeat_ms=100,
    timeout_ms=2000,
    lease_ms=1500,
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
        "--g0-voter-id", str(voter_id),
    ]
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def stop_node_graceful(proc, timeout=5.0):
    if proc is None:
        return 0
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            return -9
    return proc.returncode


def run_test(binary):
    ports = pick_ports(6)
    cports = {1: ports[0], 2: ports[1], 3: ports[2]}
    rports = {1: ports[3], 2: ports[4], 3: ports[5]}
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
                    heartbeat_ms=100,
                    timeout_ms=2000,
                    lease_ms=1500,
                )
            for nid in (1, 2, 3):
                wait_ready(cports[nid])

            # Wait for Group 0 auto-init and peer mesh convergence on all nodes.
            deadline = time.monotonic() + 10.0
            topo = {}
            while time.monotonic() < deadline:
                try:
                    c1 = RespConn(cports[1])
                    try:
                        tag_i, ci = c1.cmd("CLUSTER", "INFO")
                        tag_t, tt = c1.cmd("G0.TOPOLOGY")
                    finally:
                        c1.close()
                    if tag_i == "$" and tag_t == "$":
                        ci_kv = parse_kv(ci)
                        topo = parse_topology(tt)
                        if (
                            ci_kv.get("cluster_state") == "ok"
                            and ci_kv.get("cluster_slots_assigned") == "16384"
                            and ci_kv.get("cluster_known_nodes") == "3"
                            and len(topo) == 3
                        ):
                            all_peers = True
                            for nid in (1, 2, 3):
                                cn = RespConn(cports[nid])
                                try:
                                    inf_kv = parse_kv(cn.cmd("INFO")[1])
                                finally:
                                    cn.close()
                                if int(inf_kv.get("repl_connected_peers", "0")) < 2:
                                    all_peers = False
                                    break
                            if all_peers:
                                break
                except OSError:
                    pass
                time.sleep(0.08)
            assert len(topo) == 3, f"cluster did not initialize: {topo}"
            time.sleep(0.3)

            # Pick a non-leader primary (node 2 or 3).
            victim_id = None
            victim_pids = []
            for cand in (2, 3):
                pids = [pid for pid, p in topo.items() if p["primary"] == cand]
                if pids:
                    victim_id = cand
                    victim_pids = pids
                    break
            assert victim_id is not None and victim_pids, f"no primary on node 2/3: {topo}"
            victim_pid = victim_pids[0]
            old_isr = list(topo[victim_pid]["isr"])
            assert len(old_isr) >= 2, f"expected >=2 ISR replicas: {topo[victim_pid]}"

            # Prepare durable keys targeting the victim partition as well as all partitions.
            c1 = RespConn(cports[1])
            try:
                v_lo, v_hi = topo[victim_pid]["slots"]
                victim_keys = [
                    find_key_for_partition(c1, v_lo, v_hi, f"frequency_caps:handoff:v{i}")[0]
                    for i in range(16)
                ]
                other_keys = []
                for pid, pinfo in topo.items():
                    if pid != victim_pid:
                        lo, hi = pinfo["slots"]
                        for i in range(4):
                            k, _ = find_key_for_partition(
                                c1, lo, hi, f"frequency_caps:handoff:p{pid}_{i}"
                            )
                            other_keys.append(k)
            finally:
                c1.close()

            all_keys = victim_keys + other_keys
            seed_ports = [cports[1], cports[3] if victim_id == 2 else cports[2], cports[victim_id]]

            acked = {}
            acked_lock = threading.Lock()

            # Write initial durable keys.
            for idx, k in enumerate(all_keys):
                val = f"init-{idx}"
                res = cluster_cmd(seed_ports, "SET", k, val)
                assert res == ("+", "OK"), f"initial SET failed for {k}: {res}"
                acked[k] = val

            # Background client issuing continuous durable SET + GET across SIGTERM & restart.
            stop_bg = threading.Event()
            bg_errors = []
            bg_stats = {"sets": 0, "gets": 0, "sets_after_sigterm": 0}
            sigterm_sent = threading.Event()

            def bg_worker():
                seq = 0
                while not stop_bg.is_set():
                    k = victim_keys[seq % len(victim_keys)]
                    v = f"live-{seq}"
                    seq += 1
                    try:
                        tag, resp = cluster_cmd(seed_ports, "SET", k, v, max_redirects=25)
                        if tag == "+" and resp == "OK":
                            with acked_lock:
                                acked[k] = v
                                bg_stats["sets"] += 1
                                if sigterm_sent.is_set():
                                    bg_stats["sets_after_sigterm"] += 1
                            # Immediately verify durable GET sees the acknowledged value.
                            gtag, gval = cluster_cmd(seed_ports, "GET", k, max_redirects=25)
                            if gtag != "$" or gval != v:
                                bg_errors.append(
                                    f"stale/missing GET for {k}: expected {v!r}, got {(gtag, gval)!r}"
                                )
                                return
                            with acked_lock:
                                bg_stats["gets"] += 1
                        else:
                            bg_errors.append(f"unexpected SET reply for {k}: {(tag, resp)!r}")
                            return
                    except Exception as exc:
                        if not stop_bg.is_set():
                            bg_errors.append(f"bg_worker exception on {k}: {exc}")
                            return
                    time.sleep(0.01)

            bg_thread = threading.Thread(target=bg_worker, daemon=True)
            bg_thread.start()
            time.sleep(0.4)

            # Send SIGTERM to the victim primary and measure handoff latency.
            t_sigterm = time.monotonic()
            procs[victim_id].send_signal(signal.SIGTERM)
            sigterm_sent.set()

            handoff_ms = None
            new_primary = None
            poll_deadline = t_sigterm + 3.0
            while time.monotonic() < poll_deadline:
                try:
                    c1 = RespConn(cports[1], timeout=1.0)
                    try:
                        tag_t, tt = c1.cmd("G0.TOPOLOGY")
                    finally:
                        c1.close()
                    if tag_t == "$":
                        cur_topo = parse_topology(tt)
                        if victim_pid in cur_topo and cur_topo[victim_pid]["primary"] != victim_id:
                            handoff_ms = (time.monotonic() - t_sigterm) * 1000.0
                            new_primary = cur_topo[victim_pid]["primary"]
                            break
                except OSError:
                    pass
                time.sleep(0.01)

            assert handoff_ms is not None, "leadership did not hand off after SIGTERM"
            assert handoff_ms < 1000.0, (
                f"graceful handoff took {handoff_ms:.1f} ms (>= 1000 ms; "
                f"heartbeat_timeout_ms=2000, lease_ms=1500)"
            )
            assert new_primary in old_isr and new_primary != victim_id, (
                f"unexpected new primary {new_primary}, old_isr={old_isr}"
            )

            # Verify clean exit (returncode == 0).
            rc = procs[victim_id].wait(timeout=5.0)
            assert rc == 0, f"victim node {victim_id} exited with code {rc}"

            # Keep background writes running on the new primary.
            time.sleep(0.6)

            # Restart the stopped node and verify it rejoins cleanly.
            procs[victim_id] = start_cluster_node(
                binary,
                root / f"n{victim_id}.db",
                cports[victim_id],
                rports[victim_id],
                victim_id,
                g0_voters_csv,
                cfg,
                voter_id=victim_id,
                shards=3,
                g0_rf=3,
                heartbeat_ms=100,
                timeout_ms=2000,
                lease_ms=1500,
            )
            wait_ready(cports[victim_id])
            time.sleep(0.5)

            # Stop background client and verify zero errors & zero lost durable writes.
            stop_bg.set()
            bg_thread.join(timeout=10.0)
            assert not bg_thread.is_alive(), "background client thread did not exit"
            assert not bg_errors, f"background client errors: {bg_errors}"
            assert bg_stats["sets"] > 0 and bg_stats["sets_after_sigterm"] > 0, (
                f"insufficient background writes: {bg_stats}"
            )

            with acked_lock:
                snapshot_acked = dict(acked)
            for k, expected in snapshot_acked.items():
                got = cluster_cmd(seed_ports, "GET", k)
                assert got == ("$", expected), (
                    f"lost durable write for {k}: expected {expected!r}, got {got!r}"
                )

            # Gracefully stop all remaining nodes and verify clean exit codes.
            for nid in (2, 3, 1):
                rc = stop_node_graceful(procs.pop(nid, None))
                assert rc == 0, f"node {nid} exited with non-zero code {rc}"

            print(
                f"graceful_handoff PASS: victim=node{victim_id} part={victim_pid} "
                f"new_primary=node{new_primary} handoff_ms={handoff_ms:.1f} "
                f"acked_keys={len(snapshot_acked)} bg_sets={bg_stats['sets']} "
                f"bg_sets_after_sigterm={bg_stats['sets_after_sigterm']}"
            )
        finally:
            for proc in procs.values():
                if proc is not None and proc.poll() is None:
                    proc.kill()
                    proc.wait()


def main():
    if len(sys.argv) < 2:
        print("usage: graceful_handoff.py <path/to/towerd>", file=sys.stderr)
        return 2
    run_test(sys.argv[1])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
