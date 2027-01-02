#!/usr/bin/env python3
"""Gate #4: Production Endurance Soak Harness (Local 15s/30s & 24h/72h Multi-Host GCE).

Supports TWO modes:
  1. `--local --binary build/towerd`: Spins up a self-contained 3-node `towerd --cluster-mode`
     cluster on localhost for fast local verification (e.g. 15s-30s).
  2. `--nodes 1=IP:PORT,2=IP:PORT,3=IP:PORT`: Connects to an existing multi-host GCE cluster
     for 24h/72h production endurance soak testing.

Features:
  - Continuous multi-threaded mixed AdTech workload:
      GET, GETMETA, SET (periodic/async namespaces), durable INCRLIMIT, CAS
      with periodic durability/consistency verification checkpoints.
  - Samples `INFO` every `--sample-interval` seconds (default 60s, auto-clamped for short runs)
    across all nodes, tracking RSS memory growth (flags unbounded leaks), `keys`,
    `cache_page_misses`, and error rates.
  - Optional fault injection & operational checks:
      * `--rolling-restart-interval <sec>`: periodic graceful SIGTERM rolling restarts
      * `--sigkill-interval <sec>`: periodic SIGKILL primary crash + recovery checks
      * `--backup-interval <sec>` + `--towerctl <path>`: periodic online `towerctl backup` checks
  - Emits periodic progress logs and structured JSON summary (`--json-out` or stdout).
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple


def pick_ports(count: int) -> List[int]:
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


def encode_cmd(*parts: Any) -> bytes:
    out = [f"*{len(parts)}\r\n".encode()]
    for p in parts:
        b = p.encode("utf-8") if isinstance(p, str) else str(p).encode("utf-8")
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


class RespConn:
    def __init__(self, host: str, port: int, timeout: float = 3.0):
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

    def _read_resp(self) -> Tuple[str, Any]:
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

    def cmd(self, *parts: Any) -> Tuple[str, Any]:
        self.sock.sendall(encode_cmd(*parts))
        return self._read_resp()

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def crc16_slot(key: str) -> int:
    s = key
    lb = s.find("{")
    if lb != -1:
        rb = s.find("}", lb + 1)
        if rb != -1 and rb > lb + 1:
            s = s[lb + 1 : rb]
    crc = 0
    for b in s.encode("utf-8"):
        crc ^= b << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xFFFF if (crc & 0x8000) else (crc << 1) & 0xFFFF
    return crc & 0x3FFF


def parse_kv(text: str) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for line in text.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def parse_topology(text: str) -> Dict[int, Dict[str, Any]]:
    parts: Dict[int, Dict[str, Any]] = {}
    for line in text.splitlines():
        if not line.startswith("part="):
            continue
        fields: Dict[str, str] = {}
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


def parse_nodes(spec: str) -> Dict[int, Tuple[str, int]]:
    out: Dict[int, Tuple[str, int]] = {}
    for tok in spec.split(","):
        tok = tok.strip()
        if not tok:
            continue
        nid_s, addr = tok.split("=", 1)
        host, port_s = addr.rsplit(":", 1)
        out[int(nid_s)] = (host, int(port_s))
    if len(out) < 1:
        raise ValueError("--nodes requires at least 1 node")
    return out


def get_local_rss_kib(pid: int) -> Optional[int]:
    try:
        res = subprocess.run(
            ["ps", "-o", "rss=", "-p", str(pid)],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        if res.returncode == 0 and res.stdout.strip().isdigit():
            return int(res.stdout.strip())
    except Exception:
        pass
    return None


def get_remote_rss_kib(ssh_prefix: List[str], host: str) -> Optional[int]:
    try:
        res = subprocess.run(
            ssh_prefix + [host, "ps -C towerd -o rss= | awk '{s+=$1} END {print s+0}'"],
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        if res.returncode == 0 and res.stdout.strip().isdigit():
            val = int(res.stdout.strip())
            return val if val > 0 else None
    except Exception:
        pass
    return None


class LocalCluster:
    """Manages a local 3-node `towerd --cluster-mode` cluster for fast soak verification."""

    def __init__(self, binary: str, root: Path):
        self.binary = binary
        self.root = root
        ports = pick_ports(6)
        self.cports = {1: ports[0], 2: ports[1], 3: ports[2]}
        self.rports = {1: ports[3], 2: ports[4], 3: ports[5]}
        self.endpoints = {nid: ("127.0.0.1", self.cports[nid]) for nid in (1, 2, 3)}
        self.g0_voters_csv = (
            f"1=127.0.0.1:{self.cports[1]},"
            f"2=127.0.0.1:{self.cports[2]},"
            f"3=127.0.0.1:{self.cports[3]}"
        )
        self.cfg_path = root / "namespaces.toml"
        self.cfg_path.write_text(
            '[namespace.fc]\n'
            'durability = "durable"\n'
            'flush_interval_ms = 10\n'
            'default_ttl = "24h"\n\n'
            '[namespace.up]\n'
            'durability = "periodic"\n'
            'flush_interval_ms = 50\n'
            'default_ttl = "1h"\n\n'
            '[namespace.ev]\n'
            'durability = "async"\n'
            'flush_interval_ms = 100\n'
            'default_ttl = "10m"\n'
        )
        self.procs: Dict[int, subprocess.Popen] = {}
        self._lock = threading.Lock()

    def start_node(self, nid: int) -> None:
        cmd = [
            self.binary,
            "--file", str(self.root / f"n{nid}.db"),
            "--port", str(self.cports[nid]),
            "--shards", "3",
            "--pages", "4096",
            "--keys", "4096",
            "--reactor",
            "--ring",
            "--config", str(self.cfg_path),
            "--repl-node-id", str(nid),
            "--repl-listen", f"127.0.0.1:{self.rports[nid]}",
            "--repl-host", "127.0.0.1",
            "--cluster-mode",
            "--g0-voters", self.g0_voters_csv,
            "--g0-voter-id", str(nid),
            "--g0-partitions", "3",
            "--g0-rf", "3",
            "--slot-scheme", "crc16",
            "--auto-failover",
            "--g0-heartbeat-ms", "80",
            "--g0-timeout-ms", "450",
            "--g0-lease-ms", "350",
        ]
        with self._lock:
            self.procs[nid] = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

    def stop_node(self, nid: int, kill: bool = False) -> None:
        with self._lock:
            proc = self.procs.get(nid)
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

    def wait_ready(self, nid: int, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        port = self.cports[nid]
        while time.monotonic() < deadline:
            try:
                c = RespConn("127.0.0.1", port, timeout=1.0)
                try:
                    if c.cmd("PING") == ("+", "PONG"):
                        return
                finally:
                    c.close()
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"local node {nid} on port {port} did not become ready")

    def start_all(self) -> None:
        for nid in (1, 2, 3):
            self.start_node(nid)
        for nid in (1, 2, 3):
            self.wait_ready(nid)
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            try:
                c = RespConn("127.0.0.1", self.cports[1], timeout=1.5)
                try:
                    ti, ci = c.cmd("CLUSTER", "INFO")
                    tinf, inf = c.cmd("INFO")
                finally:
                    c.close()
                if ti == "$" and tinf == "$":
                    ci_kv = parse_kv(ci)
                    inf_kv = parse_kv(inf)
                    if (
                        ci_kv.get("cluster_state") == "ok"
                        and ci_kv.get("cluster_slots_assigned") == "16384"
                        and int(inf_kv.get("repl_connected_peers", "0")) >= 2
                    ):
                        time.sleep(0.25)
                        return
            except OSError:
                pass
            time.sleep(0.08)
        raise RuntimeError("local 3-node cluster did not converge")

    def stop_all(self) -> None:
        for nid in list(self.procs.keys()):
            self.stop_node(nid, kill=False)

    def pid_of(self, nid: int) -> Optional[int]:
        with self._lock:
            p = self.procs.get(nid)
            return p.pid if (p is not None and p.poll() is None) else None


class ClusterSmartClient:
    """Thread-safe smart Redis Cluster client with -MOVED / -ASK / -TRYAGAIN handling."""

    def __init__(self, endpoints: Dict[int, Tuple[str, int]]):
        self.endpoints = dict(endpoints)
        self._lock = threading.Lock()
        self._slot_map: List[Tuple[int, int, str, int]] = []
        self._tls = threading.local()
        self.refresh_slots()

    def _get_conn(self, host: str, port: int) -> RespConn:
        conns: Optional[Dict[Tuple[str, int], RespConn]] = getattr(self._tls, "conns", None)
        if conns is None:
            conns = {}
            self._tls.conns = conns
        key = (host, port)
        c = conns.get(key)
        if c is None:
            c = RespConn(host, port, timeout=2.5)
            conns[key] = c
        return c

    def _drop_conn(self, host: str, port: int) -> None:
        conns: Optional[Dict[Tuple[str, int], RespConn]] = getattr(self._tls, "conns", None)
        if conns and (host, port) in conns:
            conns.pop((host, port)).close()

    def refresh_slots(self) -> bool:
        for _, (h, p) in self.endpoints.items():
            try:
                c = RespConn(h, p, timeout=1.5)
                try:
                    tag, rows = c.cmd("CLUSTER", "SLOTS")
                finally:
                    c.close()
                if tag == "*" and rows:
                    new_map = []
                    for _, row in rows:
                        lo = int(row[0][1])
                        hi = int(row[1][1])
                        master = row[2][1]
                        new_map.append((lo, hi, str(master[0][1]), int(master[1][1])))
                    with self._lock:
                        self._slot_map = new_map
                    return True
            except OSError:
                continue
        return False

    def _pick(self, slot: int) -> Tuple[str, int]:
        with self._lock:
            for lo, hi, h, p in self._slot_map:
                if lo <= slot <= hi:
                    return h, p
        return next(iter(self.endpoints.values()))

    def exec_keyed(self, key: str, *args: Any, max_tries: int = 16) -> Tuple[bool, Any]:
        slot = crc16_slot(key)
        host, port = self._pick(slot)
        last_err: Any = "unavailable"
        for _ in range(max_tries):
            try:
                c = self._get_conn(host, port)
                tag, val = c.cmd(*args)
                if tag == "-" and isinstance(val, str):
                    if val.startswith("MOVED "):
                        _, _, hp = val.split()
                        mh, mp = hp.rsplit(":", 1)
                        host, port = mh, int(mp)
                        self.refresh_slots()
                        continue
                    if val.startswith("ASK "):
                        _, _, hp = val.split()
                        mh, mp = hp.rsplit(":", 1)
                        ac = self._get_conn(mh, int(mp))
                        ac.cmd("ASKING")
                        tag2, val2 = ac.cmd(*args)
                        if tag2 != "-":
                            return True, (tag2, val2)
                        last_err = val2
                        continue
                    if val.startswith("TRYAGAIN") or val.startswith("BUSY"):
                        last_err = val
                        time.sleep(0.05)
                        self.refresh_slots()
                        host, port = self._pick(slot)
                        continue
                    return False, val
                return True, (tag, val)
            except OSError as e:
                self._drop_conn(host, port)
                last_err = str(e)
                time.sleep(0.05)
                self.refresh_slots()
                host, port = self._pick(slot)
        return False, last_err


def sample_cluster_info(
    endpoints: Dict[int, Tuple[str, int]],
    local_cluster: Optional[LocalCluster],
    ssh_prefix: Optional[List[str]],
) -> Dict[str, Any]:
    ts = time.time()
    nodes_out: Dict[str, Any] = {}
    for nid, (host, port) in sorted(endpoints.items()):
        entry: Dict[str, Any] = {"host": host, "port": port, "reachable": False}
        try:
            c = RespConn(host, port, timeout=2.0)
            try:
                tag, body = c.cmd("INFO")
            finally:
                c.close()
            if tag == "$" and isinstance(body, str):
                kv = parse_kv(body)
                entry["reachable"] = True
                entry["keys"] = int(kv.get("keys", "0"))
                entry["cache_page_hits"] = int(kv.get("cache_page_hits", "0"))
                entry["cache_page_misses"] = int(kv.get("cache_page_misses", "0"))
                entry["rejected_commands"] = int(kv.get("rejected_commands", "0"))
                entry["repl_connected_peers"] = int(kv.get("repl_connected_peers", "0"))
                if "used_memory_rss" in kv and kv["used_memory_rss"].isdigit():
                    entry["rss_kib"] = int(kv["used_memory_rss"]) // 1024
        except OSError as e:
            entry["error"] = str(e)

        if "rss_kib" not in entry:
            if local_cluster is not None:
                pid = local_cluster.pid_of(nid)
                if pid is not None:
                    rss = get_local_rss_kib(pid)
                    if rss is not None:
                        entry["rss_kib"] = rss
            elif ssh_prefix:
                rss = get_remote_rss_kib(ssh_prefix, host)
                if rss is not None:
                    entry["rss_kib"] = rss

        nodes_out[str(nid)] = entry
    return {"ts": round(ts, 3), "nodes": nodes_out}


def detect_memory_leak(
    samples: List[Dict[str, Any]], max_growth_ratio: float, min_growth_mib: float
) -> List[Dict[str, Any]]:
    """Flag any node whose RSS grows monotonically beyond both ratio and absolute MiB thresholds."""
    findings: List[Dict[str, Any]] = []
    if len(samples) < 2:
        return findings
    node_ids = sorted(samples[0]["nodes"].keys())
    for nid in node_ids:
        series = [
            s["nodes"][nid]["rss_kib"]
            for s in samples
            if nid in s["nodes"] and isinstance(s["nodes"][nid].get("rss_kib"), int)
        ]
        if len(series) < 2:
            continue
        baseline = max(series[0], 1)
        peak = max(series)
        final = series[-1]
        growth_mib = (final - baseline) / 1024.0
        ratio = final / float(baseline)
        if ratio > max_growth_ratio and growth_mib > min_growth_mib:
            findings.append(
                {
                    "node_id": nid,
                    "baseline_rss_kib": baseline,
                    "peak_rss_kib": peak,
                    "final_rss_kib": final,
                    "growth_mib": round(growth_mib, 2),
                    "growth_ratio": round(ratio, 3),
                }
            )
    return findings


def query_topology(endpoints: Dict[int, Tuple[str, int]]) -> Optional[Dict[int, Dict[str, Any]]]:
    for _, (h, p) in endpoints.items():
        try:
            c = RespConn(h, p, timeout=2.0)
            try:
                tag, txt = c.cmd("G0.TOPOLOGY")
            finally:
                c.close()
            if tag == "$" and isinstance(txt, str):
                return parse_topology(txt)
        except OSError:
            continue
    return None


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(
        description="Production endurance soak harness for TowerDB clusters (local & multi-host GCE)."
    )
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--local", action="store_true", help="Launch a local 3-node cluster for soak verification")
    mode.add_argument("--nodes", default="", help="Comma-separated ID=IP:PORT list for live multi-host soak")

    ap.add_argument("--binary", default="build/towerd", help="Path to towerd binary (for --local)")
    ap.add_argument("--towerctl", default="", help="Optional path to towerctl binary for online backup checks")
    ap.add_argument("--duration", type=float, default=30.0, help="Total soak duration in seconds")
    ap.add_argument("--threads", type=int, default=4, help="Concurrent workload worker threads")
    ap.add_argument("--keyspace", type=int, default=512, help="Number of keys per namespace")
    ap.add_argument("--sample-interval", type=float, default=60.0, help="INFO/RSS sampling interval in seconds")
    ap.add_argument("--checkpoint-interval", type=float, default=10.0, help="Verification checkpoint interval in seconds")
    ap.add_argument("--rolling-restart-interval", type=float, default=0.0, help="Graceful SIGTERM rolling restart interval (0=off)")
    ap.add_argument("--sigkill-interval", type=float, default=0.0, help="SIGKILL primary crash interval (0=off)")
    ap.add_argument("--backup-interval", type=float, default=0.0, help="Online towerctl backup check interval (0=off)")
    ap.add_argument("--ssh-cmd", default="", help="Optional SSH command prefix for remote RSS & restarts in --nodes mode")
    ap.add_argument("--restart-script", default="/tmp/start_towerd.sh", help="Remote restart script for --nodes faults")
    ap.add_argument("--max-error-rate", type=float, default=0.02, help="Fail if non-transient error rate exceeds this fraction")
    ap.add_argument("--max-rss-growth-ratio", type=float, default=2.0, help="RSS leak threshold ratio (final / baseline)")
    ap.add_argument("--max-rss-growth-mib", type=float, default=128.0, help="RSS leak threshold absolute MiB growth")
    ap.add_argument("--seed", type=int, default=20260420, help="Deterministic RNG seed")
    ap.add_argument("--json-out", default="", help="Write structured JSON report to this file")
    args = ap.parse_args(argv)

    ssh_prefix = shlex.split(args.ssh_cmd) if args.ssh_cmd else None
    sample_interval = min(args.sample_interval, max(1.0, args.duration / 3.0))
    checkpoint_interval = min(args.checkpoint_interval, max(2.0, args.duration / 2.0))

    tmp_ctx = tempfile.TemporaryDirectory() if args.local or args.backup_interval > 0 else None
    tmp_root = Path(tmp_ctx.name) if tmp_ctx else Path("/tmp")
    local_cluster: Optional[LocalCluster] = None

    try:
        if args.local:
            local_cluster = LocalCluster(args.binary, tmp_root)
            local_cluster.start_all()
            endpoints = local_cluster.endpoints
        else:
            endpoints = parse_nodes(args.nodes)

        client = ClusterSmartClient(endpoints)

        # Shared workload counters & durable checkpoint oracle.
        stats_lock = threading.Lock()
        op_counts: Dict[str, int] = {"GET": 0, "GETMETA": 0, "SET_PERIODIC": 0, "SET_ASYNC": 0, "INCRLIMIT": 0, "CAS": 0}
        op_errors: Dict[str, int] = {k: 0 for k in op_counts}
        incr_oracle: Dict[str, int] = {}  # durable INCRLIMIT keys -> expected sum of allowed increments
        incr_locks = [threading.Lock() for _ in range(32)]
        stop_event = threading.Event()

        # Pre-seed periodic/async/CAS keys so initial GET/GETMETA/CAS hit live keys.
        seed_count = min(args.keyspace, 64)
        for i in range(seed_count):
            client.exec_keyed(f"up:p:{i}", "SET", f"up:p:{i}", f"init-{i}")
            client.exec_keyed(f"ev:a:{i}", "SET", f"ev:a:{i}", f"ev-{i}")
            client.exec_keyed(f"fc:cas:{i}", "SET", f"fc:cas:{i}", f"cas-init-{i}")

        def worker(tid: int) -> None:
            rng = random.Random(args.seed + tid * 997)
            local_ops = {k: 0 for k in op_counts}
            local_errs = {k: 0 for k in op_counts}
            iters = 0
            while not stop_event.is_set():
                r = rng.random()
                k_idx = rng.randrange(args.keyspace)
                if r < 0.35:
                    op_name = "GET"
                    key = f"up:p:{k_idx % seed_count}"
                    ok, _ = client.exec_keyed(key, "GET", key)
                elif r < 0.55:
                    op_name = "GETMETA"
                    key = f"fc:cas:{k_idx % seed_count}"
                    ok, _ = client.exec_keyed(key, "GETMETA", key)
                elif r < 0.70:
                    op_name = "SET_PERIODIC"
                    key = f"up:p:{k_idx}"
                    ok, _ = client.exec_keyed(key, "SET", key, f"v-{tid}-{iters}")
                elif r < 0.80:
                    op_name = "SET_ASYNC"
                    key = f"ev:a:{k_idx}"
                    ok, _ = client.exec_keyed(key, "SET", key, f"e-{tid}-{iters}")
                elif r < 0.90:
                    op_name = "INCRLIMIT"
                    slot_idx = k_idx % len(incr_locks)
                    key = f"fc:cap:{slot_idx}"
                    with incr_locks[slot_idx]:
                        ok, res = client.exec_keyed(key, "INCRLIMIT", key, "1", "1000000000", "EX", "86400")
                        if ok and isinstance(res, tuple) and res[0] == "*" and len(res[1]) >= 2:
                            allowed = int(res[1][0][1])
                            if allowed == 1:
                                incr_oracle[key] = incr_oracle.get(key, 0) + 1
                else:
                    op_name = "CAS"
                    key = f"fc:cas:{k_idx % seed_count}"
                    ok_m, meta = client.exec_keyed(key, "GETMETA", key)
                    if ok_m and isinstance(meta, tuple) and meta[0] == "*" and meta[1] and len(meta[1]) >= 3:
                        ver = str(meta[1][2][1])
                    else:
                        ver = "0"
                    ok, _ = client.exec_keyed(key, "CAS", key, ver, f"cas-{tid}-{iters}")

                local_ops[op_name] += 1
                if not ok:
                    local_errs[op_name] += 1
                iters += 1
                if (iters & 63) == 0:
                    with stats_lock:
                        for k in op_counts:
                            op_counts[k] += local_ops[k]
                            op_errors[k] += local_errs[k]
                            local_ops[k] = 0
                            local_errs[k] = 0
            with stats_lock:
                for k in op_counts:
                    op_counts[k] += local_ops[k]
                    op_errors[k] += local_errs[k]

        t0 = time.monotonic()
        end_time = t0 + args.duration
        samples: List[Dict[str, Any]] = []
        checkpoints: List[Dict[str, Any]] = []
        fault_events: List[Dict[str, Any]] = []
        backup_events: List[Dict[str, Any]] = []

        # Initial baseline sample.
        samples.append(sample_cluster_info(endpoints, local_cluster, ssh_prefix))

        threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(args.threads)]
        for th in threads:
            th.start()

        next_sample = t0 + sample_interval
        next_ckpt = t0 + checkpoint_interval
        next_restart = t0 + args.rolling_restart_interval if args.rolling_restart_interval > 0 else float("inf")
        if args.sigkill_interval > 0:
            # Stagger SIGKILL away from rolling restarts so two voters are never cycled together.
            if args.rolling_restart_interval > 0:
                next_sigkill = t0 + (min(args.rolling_restart_interval, args.sigkill_interval) / 2.0)
            else:
                next_sigkill = t0 + args.sigkill_interval
        else:
            next_sigkill = float("inf")
        next_backup = t0 + args.backup_interval if args.backup_interval > 0 else float("inf")
        restart_rr = 0
        backup_idx = 0

        def wait_all_nodes_reachable(timeout_s: float = 30.0) -> bool:
            deadline = time.monotonic() + timeout_s
            while time.monotonic() < deadline:
                all_up = True
                for _, (h, p) in endpoints.items():
                    try:
                        c = RespConn(h, p, timeout=1.5)
                        try:
                            tag, _ = c.cmd("PING")
                            if tag == "-":
                                all_up = False
                        finally:
                            c.close()
                    except OSError:
                        all_up = False
                    if not all_up:
                        break
                if all_up:
                    return True
                time.sleep(0.5)
            return False

        def wait_node_ready(nid: int, timeout_s: float = 20.0) -> bool:
            h, p = endpoints[nid]
            deadline = time.monotonic() + timeout_s
            while time.monotonic() < deadline:
                try:
                    c = RespConn(h, p, timeout=1.5)
                    try:
                        tag, _ = c.cmd("PING")
                        if tag != "-":
                            return True
                    finally:
                        c.close()
                except OSError:
                    pass
                time.sleep(0.5)
            return False

        try:
            while True:
                now = time.monotonic()
                if now >= end_time:
                    break

                # Periodic INFO/RSS sampling
                if now >= next_sample:
                    s = sample_cluster_info(endpoints, local_cluster, ssh_prefix)
                    samples.append(s)
                    with stats_lock:
                        tot_ops = sum(op_counts.values())
                        tot_err = sum(op_errors.values())
                    elapsed = now - t0
                    rss_str = ",".join(
                        f"n{nid}={info.get('rss_kib', -1)}KiB"
                        for nid, info in sorted(s["nodes"].items())
                    )
                    keys_str = ",".join(
                        f"n{nid}={info.get('keys', -1)}"
                        for nid, info in sorted(s["nodes"].items())
                    )
                    print(
                        f"[soak] t={elapsed:.1f}s ops={tot_ops} errs={tot_err} "
                        f"rss=[{rss_str}] keys=[{keys_str}]",
                        flush=True,
                    )
                    next_sample = now + sample_interval

                # Periodic durability checkpoint verification
                if now >= next_ckpt:
                    ckpt_ok = True
                    checked = 0
                    mismatches = 0
                    for idx, lk in enumerate(incr_locks):
                        key = f"fc:cap:{idx}"
                        with lk:
                            expected = incr_oracle.get(key)
                            if expected is None:
                                continue
                            ok, res = client.exec_keyed(key, "GET", key)
                            checked += 1
                            if not ok or not isinstance(res, tuple) or res[0] != "$" or res[1] is None:
                                ckpt_ok = False
                                mismatches += 1
                            elif int(res[1]) < expected:
                                ckpt_ok = False
                                mismatches += 1
                    checkpoints.append(
                        {
                            "t_sec": round(now - t0, 2),
                            "checked_keys": checked,
                            "mismatches": mismatches,
                            "ok": ckpt_ok,
                        }
                    )
                    next_ckpt = now + checkpoint_interval

                # Optional graceful SIGTERM rolling restart
                if now >= next_restart:
                    node_ids = sorted(endpoints.keys())
                    victim = node_ids[restart_rr % len(node_ids)]
                    restart_rr += 1
                    ev: Dict[str, Any] = {"type": "rolling_restart", "node": victim, "t_sec": round(now - t0, 2), "ok": False}
                    try:
                        if local_cluster is not None:
                            local_cluster.stop_node(victim, kill=False)
                            time.sleep(0.2)
                            local_cluster.start_node(victim)
                            local_cluster.wait_ready(victim, timeout=10.0)
                            ev["ok"] = True
                        elif ssh_prefix:
                            if not wait_all_nodes_reachable(timeout_s=30.0):
                                raise RuntimeError("cluster not fully healthy before rolling restart")
                            host = endpoints[victim][0]
                            stop_and_start = (
                                "pkill -TERM -x towerd || true; "
                                "for _ in $(seq 1 30); do pgrep -x towerd >/dev/null || break; sleep 0.5; done; "
                                "pkill -9 -x towerd 2>/dev/null || true; sleep 0.5; "
                                f"nohup {args.restart_script} </dev/null >/dev/null 2>&1 &"
                            )
                            subprocess.run(ssh_prefix + [host, stop_and_start], check=True, timeout=30)
                            if not wait_node_ready(victim, timeout_s=60.0):
                                raise RuntimeError(f"node {victim} did not become ready after rolling restart")
                            ev["ok"] = True
                    except Exception as e:
                        ev["error"] = str(e)
                    fault_events.append(ev)
                    next_restart = time.monotonic() + args.rolling_restart_interval

                # Optional SIGKILL primary crash
                if now >= next_sigkill:
                    topo = query_topology(endpoints)
                    victim = topo[0]["primary"] if (topo and 0 in topo) else sorted(endpoints.keys())[0]
                    ev = {"type": "sigkill_primary", "node": victim, "t_sec": round(now - t0, 2), "ok": False}
                    try:
                        if local_cluster is not None:
                            local_cluster.stop_node(victim, kill=True)
                            time.sleep(1.2)
                            local_cluster.start_node(victim)
                            local_cluster.wait_ready(victim, timeout=10.0)
                            ev["ok"] = True
                        elif ssh_prefix:
                            if not wait_all_nodes_reachable(timeout_s=30.0):
                                raise RuntimeError("cluster not fully healthy before sigkill")
                            host = endpoints[victim][0]
                            kill_and_start = (
                                "pkill -9 -x towerd || true; "
                                "for _ in $(seq 1 10); do pgrep -x towerd >/dev/null || break; sleep 0.2; done; "
                                "sleep 2.0; "
                                f"nohup {args.restart_script} </dev/null >/dev/null 2>&1 &"
                            )
                            subprocess.run(ssh_prefix + [host, kill_and_start], check=True, timeout=30)
                            if not wait_node_ready(victim, timeout_s=60.0):
                                raise RuntimeError(f"node {victim} did not become ready after sigkill")
                            ev["ok"] = True
                    except Exception as e:
                        ev["error"] = str(e)
                    fault_events.append(ev)
                    next_sigkill = time.monotonic() + args.sigkill_interval

                # Optional online towerctl backup check
                if now >= next_backup and args.towerctl:
                    backup_idx += 1
                    ep_list = list(endpoints.values())
                    host, port = ep_list[backup_idx % len(ep_list)]
                    bak_path = tmp_root / f"soak_backup_{backup_idx}.twrbak"
                    bev: Dict[str, Any] = {"t_sec": round(now - t0, 2), "host": host, "port": port, "ok": False}
                    try:
                        for attempt in range(3):
                            res = subprocess.run(
                                [args.towerctl, "backup", host, str(port), str(bak_path)],
                                capture_output=True,
                                text=True,
                                timeout=60,
                                check=False,
                            )
                            bev["returncode"] = res.returncode
                            bev["attempts"] = attempt + 1
                            if res.returncode == 0 and "backup ok" in res.stdout:
                                bev["ok"] = True
                                break
                            if "BUSY" in res.stderr or "BUSY" in res.stdout:
                                time.sleep(1.0)
                                continue
                            break
                        if bak_path.exists():
                            bev["bytes"] = bak_path.stat().st_size
                            bak_path.unlink(missing_ok=True)
                    except Exception as e:
                        bev["error"] = str(e)
                    backup_events.append(bev)
                    next_backup = time.monotonic() + args.backup_interval

                time.sleep(0.2)
        finally:
            stop_event.set()
            for th in threads:
                th.join(timeout=5.0)

        # Final sample & durability checkpoint.
        samples.append(sample_cluster_info(endpoints, local_cluster, ssh_prefix))
        final_mismatches = 0
        final_checked = 0
        for idx, lk in enumerate(incr_locks):
            key = f"fc:cap:{idx}"
            expected = incr_oracle.get(key)
            if expected is None:
                continue
            ok, res = client.exec_keyed(key, "GET", key)
            final_checked += 1
            if not ok or not isinstance(res, tuple) or res[0] != "$" or res[1] is None or int(res[1]) < expected:
                final_mismatches += 1
        checkpoints.append(
            {
                "t_sec": round(time.monotonic() - t0, 2),
                "checked_keys": final_checked,
                "mismatches": final_mismatches,
                "ok": final_mismatches == 0,
                "final": True,
            }
        )

        total_ops = sum(op_counts.values())
        total_errs = sum(op_errors.values())
        error_rate = (total_errs / total_ops) if total_ops > 0 else 1.0
        leaks = detect_memory_leak(samples, args.max_rss_growth_ratio, args.max_rss_growth_mib)
        ckpt_failed = any(not c["ok"] for c in checkpoints)
        backup_failed = any(not b["ok"] for b in backup_events)
        fault_failed = any(not f["ok"] for f in fault_events)
        passed = (
            total_ops > 0
            and error_rate <= args.max_error_rate
            and len(leaks) == 0
            and not ckpt_failed
            and not backup_failed
            and not fault_failed
        )

        report = {
            "mode": "local" if args.local else "nodes",
            "duration_sec": round(time.monotonic() - t0, 2),
            "threads": args.threads,
            "total_ops": total_ops,
            "total_errors": total_errs,
            "error_rate": round(error_rate, 6),
            "ops_by_type": op_counts,
            "errors_by_type": op_errors,
            "checkpoints": checkpoints,
            "fault_events": fault_events,
            "backup_events": backup_events,
            "memory_leak_findings": leaks,
            "samples": samples,
            "passed": passed,
        }

        if args.json_out:
            Path(args.json_out).write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({k: v for k, v in report.items() if k != "samples"}, indent=2), flush=True)
        return 0 if passed else 1
    finally:
        if local_cluster is not None:
            local_cluster.stop_all()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


if __name__ == "__main__":
    sys.exit(main())
