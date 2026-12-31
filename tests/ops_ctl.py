#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""End-to-end M20 operational tooling & Prometheus /metrics integration test.

Exercises:
1. 4-node towerd --cluster-mode cluster (3 Group 0 voters + 4th data-only node).
2. `towerctl cluster status`, `add-replica`, `rebalance`, `drain`, `remove-replica`,
   and `failover`.
3. `tools/metrics_exporter.py --once` and live HTTP `GET /metrics` Prometheus
   exposition format validation (`towerdb_up 1`, `towerdb_cluster_state 1`,
   and non-zero `towerdb_repl_lsn` after writes).
"""
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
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
            "lease_until": int(fields["lease_until"]),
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


def cluster_cmd(seed_ports, *args, max_redirects=40):
    target_port = seed_ports[0]
    last_res = None
    seen_ports = set()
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
            next_port = int(hostport.rsplit(":", 1)[1])
            if next_port in seen_ports or next_port == target_port:
                time.sleep(0.05)
            seen_ports.add(target_port)
            target_port = next_port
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
        "--g0-heartbeat-ms", "80",
        "--g0-timeout-ms", "450",
        "--g0-lease-ms", "350",
    ]
    if voter_id > 0:
        cmd += ["--g0-voter-id", str(voter_id)]
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def stop_proc(proc):
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def run_ctl(ctl_bin, *args, expect_ok=True):
    res = subprocess.run(
        [ctl_bin, *args],
        capture_output=True,
        text=True,
        timeout=15,
    )
    if expect_ok and res.returncode != 0:
        raise AssertionError(
            f"towerctl {args} failed (rc={res.returncode}):\n"
            f"stdout={res.stdout}\nstderr={res.stderr}"
        )
    return res


def find_key_for_partition(conn, lo, hi, prefix="frequency_caps:ops"):
    for i in range(10000):
        k = f"{prefix}:{i}"
        tag, slot = conn.cmd("CLUSTER", "KEYSLOT", k)
        assert tag == ":"
        if lo <= slot <= hi:
            return k, slot
    raise RuntimeError(f"no key found in slot range {lo}-{hi}")


EXPECTED_METRICS = [
    "towerdb_up",
    "towerdb_cluster_state",
    "towerdb_cluster_epoch",
    "towerdb_cluster_known_nodes",
    "towerdb_cluster_slots_assigned",
    "towerdb_cluster_slots_ok",
    "towerdb_repl_epoch",
    "towerdb_repl_lsn",
    "towerdb_repl_connected_peers",
    "towerdb_storage_pages_read_total",
    "towerdb_storage_pages_written_total",
    "towerdb_cache_hits_total",
    "towerdb_cache_misses_total",
    "towerdb_keys_total",
]

SAMPLE_RE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)\{instance="([^"]+)"\}\s+(-?[0-9]+(?:\.[0-9]+)?)$')


def parse_and_validate_prometheus(text, expected_instances):
    helps = set()
    types = {}
    samples = {}  # (metric, instance) -> float
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("# HELP "):
            parts = line.split(" ", 3)
            assert len(parts) >= 4, f"bad HELP line: {line}"
            helps.add(parts[2])
        elif line.startswith("# TYPE "):
            parts = line.split(" ", 3)
            assert len(parts) == 4 and parts[3] in ("gauge", "counter"), f"bad TYPE line: {line}"
            types[parts[2]] = parts[3]
        elif line.startswith("#"):
            continue
        else:
            m = SAMPLE_RE.match(line)
            assert m is not None, f"malformed Prometheus sample line: {line!r}"
            metric, inst, val_s = m.group(1), m.group(2), m.group(3)
            samples[(metric, inst)] = float(val_s)

    for metric in EXPECTED_METRICS:
        assert metric in helps, f"missing # HELP for {metric}"
        assert metric in types, f"missing # TYPE for {metric}"
        for inst in expected_instances:
            assert (metric, inst) in samples, f"missing sample for {metric}{{instance={inst!r}}}"

    for inst in expected_instances:
        assert samples[("towerdb_up", inst)] == 1.0, (inst, samples[("towerdb_up", inst)])
        assert samples[("towerdb_cluster_state", inst)] == 1.0, (
            inst,
            samples[("towerdb_cluster_state", inst)],
        )
        assert samples[("towerdb_cluster_known_nodes", inst)] == float(len(expected_instances))
        assert samples[("towerdb_cluster_slots_assigned", inst)] == 16384.0
        assert samples[("towerdb_cluster_slots_ok", inst)] == 16384.0

    max_lsn = max(samples[("towerdb_repl_lsn", inst)] for inst in expected_instances)
    assert max_lsn > 0.0, f"expected non-zero towerdb_repl_lsn after writes, got {max_lsn}"
    return samples


def run_test(towerd_bin, towerctl_bin):
    repo_root = Path(__file__).resolve().parent.parent
    exporter_py = repo_root / "tools" / "metrics_exporter.py"
    assert exporter_py.is_file(), f"missing exporter: {exporter_py}"

    ports = pick_ports(9)
    cports = {i + 1: ports[i] for i in range(4)}
    rports = {i + 1: ports[4 + i] for i in range(4)}
    metrics_port = ports[8]
    g0_voters_csv = (
        f"1=127.0.0.1:{cports[1]},"
        f"2=127.0.0.1:{cports[2]},"
        f"3=127.0.0.1:{cports[3]}"
    )

    procs = {}
    exporter_proc = None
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
            # 1. Start 3 voters + 4th data-only node.
            for nid in (1, 2, 3):
                procs[nid] = start_cluster_node(
                    towerd_bin,
                    root / f"n{nid}.db",
                    cports[nid],
                    rports[nid],
                    nid,
                    g0_voters_csv,
                    cfg,
                    voter_id=nid,
                )
            for nid in (1, 2, 3):
                wait_ready(cports[nid])

            deadline = time.monotonic() + 10.0
            topo = {}
            while time.monotonic() < deadline:
                try:
                    c1 = RespConn(cports[1])
                    try:
                        ci = parse_kv(c1.cmd("CLUSTER", "INFO")[1])
                        topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
                        inf = parse_kv(c1.cmd("INFO")[1])
                    finally:
                        c1.close()
                    if (
                        ci.get("cluster_state") == "ok"
                        and ci.get("cluster_known_nodes") == "3"
                        and len(topo) == 3
                        and int(inf.get("repl_connected_peers", "0")) >= 2
                    ):
                        break
                except OSError:
                    pass
                time.sleep(0.08)
            assert len(topo) == 3, f"3-node cluster failed to converge: {topo}"

            procs[4] = start_cluster_node(
                towerd_bin,
                root / "n4.db",
                cports[4],
                rports[4],
                4,
                g0_voters_csv,
                cfg,
                voter_id=0,
            )
            wait_ready(cports[4])

            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                c4 = RespConn(cports[4])
                try:
                    inf4 = parse_kv(c4.cmd("INFO")[1])
                finally:
                    c4.close()
                if (
                    inf4.get("cluster_known_nodes") == "4"
                    and int(inf4.get("repl_connected_peers", "0")) >= 3
                ):
                    break
                time.sleep(0.08)
            assert inf4.get("cluster_known_nodes") == "4", inf4

            # Give reactors a brief moment to reconcile roles & leases.
            time.sleep(0.25)

            # Write durable keys to partition 0 and partition 1 so LSN > 0.
            c1 = RespConn(cports[1])
            try:
                p0_lo, p0_hi = topo[0]["slots"]
                p1_lo, p1_hi = topo[1]["slots"]
                p0_keys = [
                    find_key_for_partition(c1, p0_lo, p0_hi, f"frequency_caps:p0:{i}")
                    for i in range(6)
                ]
                p1_keys = [
                    find_key_for_partition(c1, p1_lo, p1_hi, f"frequency_caps:p1:{i}")
                    for i in range(6)
                ]
            finally:
                c1.close()

            seed_ports = [cports[1], cports[2], cports[3], cports[4]]
            for i, (k, _sl) in enumerate(p0_keys):
                assert cluster_cmd(seed_ports, "SET", k, f"v0-{i}") == ("+", "OK")
            for i, (k, _sl) in enumerate(p1_keys):
                assert cluster_cmd(seed_ports, "SET", k, f"v1-{i}") == ("+", "OK")

            # 2. towerctl cluster status
            st = run_ctl(towerctl_bin, "cluster", "status", "127.0.0.1", str(cports[1]))
            assert "Cluster Status:" in st.stdout, st.stdout
            assert "crc16_16384" in st.stdout.lower(), st.stdout
            assert "4/4 alive" in st.stdout, st.stdout
            for nid in (1, 2, 3, 4):
                assert f"node {nid} " in st.stdout, st.stdout
            for pid in (0, 1, 2):
                assert f"part {pid} " in st.stdout, st.stdout
            print("1. towerctl cluster status verified", flush=True)

            # 3. towerctl cluster add-replica 0 4 (via node 4 to also test forwarding)
            ar = run_ctl(
                towerctl_bin, "cluster", "add-replica", "127.0.0.1", str(cports[4]), "0", "4"
            )
            assert "reply=OK" in ar.stdout, ar.stdout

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
            assert 4 in topo[0]["isr"], f"node 4 did not join ISR for part 0: {topo[0]}"
            print("2. towerctl cluster add-replica + TWRLIVE1 ISR join verified", flush=True)

            # 4. towerctl cluster rebalance 0 4
            old_ep = topo[0]["epoch"]
            rb = run_ctl(
                towerctl_bin, "cluster", "rebalance", "127.0.0.1", str(cports[1]), "0", "4"
            )
            assert "primary=4:0" in rb.stdout, rb.stdout

            c1 = RespConn(cports[1])
            try:
                topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
            finally:
                c1.close()
            assert topo[0]["primary"] == 4 and topo[0]["epoch"] > old_ep, topo[0]

            # Verify writes & reads succeed after rebalance to node 4.
            assert cluster_cmd(seed_ports, "SET", p0_keys[0][0], "v0-after-rebalance") == ("+", "OK")
            assert cluster_cmd(seed_ports, "GET", p0_keys[0][0]) == ("$", "v0-after-rebalance")
            print("3. towerctl cluster rebalance verified", flush=True)

            # 5. towerctl cluster drain 4
            dr = run_ctl(towerctl_bin, "cluster", "drain", "127.0.0.1", str(cports[1]), "4")
            assert "drained part=0 from=4 to=" in dr.stdout, dr.stdout

            c1 = RespConn(cports[1])
            try:
                topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
            finally:
                c1.close()
            assert topo[0]["primary"] != 4, f"node 4 still primary after drain: {topo[0]}"
            assert cluster_cmd(seed_ports, "GET", p0_keys[0][0]) == ("$", "v0-after-rebalance")

            # Draining again when node 4 owns 0 partitions should succeed cleanly.
            dr2 = run_ctl(towerctl_bin, "cluster", "drain", "127.0.0.1", str(cports[1]), "4")
            assert "moved=0" in dr2.stdout, dr2.stdout
            print("4. towerctl cluster drain verified", flush=True)

            # 6. towerctl cluster remove-replica 0 4
            rr = run_ctl(
                towerctl_bin, "cluster", "remove-replica", "127.0.0.1", str(cports[1]), "0", "4"
            )
            assert "reply=OK" in rr.stdout, rr.stdout

            c1 = RespConn(cports[1])
            try:
                topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
            finally:
                c1.close()
            assert 4 not in topo[0]["replicas"] and 4 not in topo[0]["isr"], topo[0]
            print("5. towerctl cluster remove-replica verified", flush=True)

            # 7. towerctl cluster failover on partition 1 (using explicit now_ms past lease)
            p1_primary = topo[1]["primary"]
            p1_target = [n for n in topo[1]["isr"] if n != p1_primary][0]
            future_ms = max(int(time.time() * 1000) + 60000, topo[1]["lease_until"] + 5000)
            fo = run_ctl(
                towerctl_bin,
                "cluster",
                "failover",
                "127.0.0.1",
                str(cports[1]),
                "1",
                str(p1_target),
                str(future_ms),
            )
            assert f"primary={p1_target}" in fo.stdout, fo.stdout

            c1 = RespConn(cports[1])
            try:
                topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
            finally:
                c1.close()
            assert topo[1]["primary"] == p1_target, topo[1]
            assert cluster_cmd(seed_ports, "GET", p1_keys[0][0]) == ("$", "v1-0")
            print("6. towerctl cluster failover verified", flush=True)

            # 8. Prometheus exporter --once
            instances = [f"127.0.0.1:{cports[nid]}" for nid in (1, 2, 3, 4)]
            targets_csv = ",".join(instances)
            once_res = subprocess.run(
                [sys.executable, "-B", str(exporter_py), "--targets", targets_csv, "--once"],
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert once_res.returncode == 0, (once_res.returncode, once_res.stderr)
            parse_and_validate_prometheus(once_res.stdout, instances)
            print("7. metrics_exporter.py --once verified", flush=True)

            # 9. Prometheus exporter live HTTP GET /metrics
            exporter_proc = subprocess.Popen(
                [
                    sys.executable,
                    "-B",
                    str(exporter_py),
                    "--targets",
                    targets_csv,
                    "--listen",
                    f"127.0.0.1:{metrics_port}",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            body = None
            ctype = None
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                try:
                    with urllib.request.urlopen(
                        f"http://127.0.0.1:{metrics_port}/metrics", timeout=2.0
                    ) as resp:
                        assert resp.status == 200
                        ctype = resp.headers.get("Content-Type", "")
                        body = resp.read().decode("utf-8")
                        break
                except OSError:
                    time.sleep(0.05)
            assert body is not None, "metrics_exporter HTTP endpoint did not respond"
            assert "text/plain" in ctype, ctype
            parse_and_validate_prometheus(body, instances)
            print("8. metrics_exporter.py live HTTP GET /metrics verified", flush=True)

            print("PASS: ops_ctl integration test succeeded", flush=True)
        finally:
            stop_proc(exporter_proc)
            for p in procs.values():
                stop_proc(p)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.stderr.write(f"usage: {sys.argv[0]} <towerd> <towerctl>\n")
        sys.exit(2)
    run_test(sys.argv[1], sys.argv[2])
