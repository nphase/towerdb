#!/usr/bin/env python3
"""Multi-host Jepsen-style chaos & linearizability runner for live towerd --cluster-mode clusters.

Connects to an already-running multi-host cluster (e.g. GCE C3 Titanium NVMe VMs),
runs concurrent durable SET, GET, GETMETA, CAS, and INCRLIMIT workloads while injecting
real OS/network faults over SSH:
  1. Asymmetric/isolated network partition via `sudo iptables` + LeaderLease fencing.
  2. Live `G0.REBALANCE` + `SIGKILL` primary crash + restart WatermarkFile auto-catchup.
  3. Kernel `tc netem` latency/jitter (25ms +/- 15ms) under contended CAS + INCRLIMIT.

Reuses the exact Wing & Gong register/CAS linearizability and INCRLIMIT conservation
verifiers from tools/chaos_qual.py.
"""

from __future__ import annotations

import argparse
import json
import random
import shlex
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chaos_qual as cq


class MultiHostClient:
    """Thread-safe Redis Cluster smart client for multi-host (ip, port) endpoints."""

    def __init__(self, endpoints: Dict[int, Tuple[str, int]], recorder: cq.HistoryRecorder):
        self.endpoints = dict(endpoints)
        self.rec = recorder
        self._lock = threading.Lock()
        self._slot_map: List[Tuple[int, int, str, int]] = []
        self._tls = threading.local()
        self.refresh_slots()

    def _get_conn(self, host: str, port: int) -> cq.RespConn:
        conns: Dict[Tuple[str, int], cq.RespConn] = getattr(self._tls, "conns", None)
        if conns is None:
            conns = {}
            self._tls.conns = conns
        key = (host, port)
        c = conns.get(key)
        if c is None:
            c = cq.RespConn(port, host=host, timeout=2.5)
            conns[key] = c
        return c

    def _drop_conn(self, host: str, port: int) -> None:
        conns: Optional[Dict[Tuple[str, int], cq.RespConn]] = getattr(self._tls, "conns", None)
        if conns and (host, port) in conns:
            conns.pop((host, port)).close()

    def refresh_slots(self) -> bool:
        for _, (h, p) in self.endpoints.items():
            try:
                c = cq.RespConn(p, host=h, timeout=1.5)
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
                        mh = str(master[0][1])
                        mp = int(master[1][1])
                        new_map.append((lo, hi, mh, mp))
                    with self._lock:
                        self._slot_map = new_map
                    return True
            except OSError:
                continue
        return False

    def _pick_endpoint(self, slot: int) -> Tuple[str, int]:
        with self._lock:
            for lo, hi, h, p in self._slot_map:
                if lo <= slot <= hi:
                    return h, p
        return next(iter(self.endpoints.values()))

    def _exec(self, key: str, args: Tuple[Any, ...], max_tries: int = 25) -> Tuple[str, Any, Optional[int]]:
        slot = self._crc16_slot(key)
        host, port = self._pick_endpoint(slot)
        last_err = "unavailable"
        for attempt in range(max_tries):
            try:
                c = self._get_conn(host, port)
                tag, val = c.cmd(*args)
                if tag == "-" and isinstance(val, str):
                    if val.startswith("MOVED "):
                        parts = val.split()
                        mh, mp = parts[2].rsplit(":", 1)
                        host, port = mh, int(mp)
                        self.refresh_slots()
                        continue
                    if val.startswith("TRYAGAIN") or val.startswith("BUSY"):
                        last_err = val
                        time.sleep(0.05)
                        self.refresh_slots()
                        host, port = self._pick_endpoint(slot)
                        continue
                    return "fail", val, None
                return "ok", (tag, val), None
            except OSError as e:
                self._drop_conn(host, port)
                last_err = str(e)
                # Write may have been applied before socket drop -> unknown!
                if args[0] in ("SET", "CAS", "INCRLIMIT"):
                    return "unknown", last_err, None
                time.sleep(0.05)
                self.refresh_slots()
                host, port = self._pick_endpoint(slot)
        return ("unknown" if args[0] in ("SET", "CAS", "INCRLIMIT") else "fail"), last_err, None

    @staticmethod
    def _crc16_slot(key: str) -> int:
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

    def _record(
        self, thread_id: int, op: str, key: str, arg: Any, status: str, result: Any, t0: int, t1: int
    ) -> cq.OpEvent:
        ev = cq.OpEvent(
            op_id=self.rec.alloc_id(),
            thread_id=thread_id,
            invoke_ns=t0,
            complete_ns=t1,
            op=op,
            key=key,
            arg=arg,
            status=status,
            result=result,
            error="" if status == "ok" else str(result),
        )
        self.rec.record(ev)
        return ev

    def op_set(self, key: str, val: str, thread_id: int) -> cq.OpEvent:
        t0 = time.monotonic_ns()
        st, res, _ = self._exec(key, ("SET", key, val))
        t1 = time.monotonic_ns()
        out = res[1] if st == "ok" else res
        return self._record(thread_id, "SET", key, val, st, out, t0, t1)

    def op_get(self, key: str, thread_id: int) -> cq.OpEvent:
        t0 = time.monotonic_ns()
        st, res, _ = self._exec(key, ("GET", key))
        t1 = time.monotonic_ns()
        out = res[1] if st == "ok" else res
        return self._record(thread_id, "GET", key, None, st, out, t0, t1)

    def op_getmeta(self, key: str, thread_id: int) -> cq.OpEvent:
        t0 = time.monotonic_ns()
        st, res, _ = self._exec(key, ("GETMETA", key))
        t1 = time.monotonic_ns()
        if st == "ok":
            tag, arr = res
            if tag == "*" and arr is not None and len(arr) >= 3:
                out = (arr[0][1], str(arr[2][1]))
            else:
                out = None
        else:
            out = res
        return self._record(thread_id, "GETMETA", key, None, st, out, t0, t1)

    def op_cas(self, key: str, expected_ver: Any, new_val: str, thread_id: int) -> cq.OpEvent:
        t0 = time.monotonic_ns()
        st, res, _ = self._exec(key, ("CAS", key, str(expected_ver), new_val))
        t1 = time.monotonic_ns()
        if st == "ok":
            tag, arr = res
            if tag == "*" and arr and len(arr) >= 2:
                out = (int(arr[0][1]), str(arr[1][1]))
            else:
                st, out = "fail", res
        else:
            out = res
        return self._record(thread_id, "CAS", key, (str(expected_ver), new_val), st, out, t0, t1)

    def op_incrlimit(self, key: str, delta: int, limit: int, thread_id: int) -> cq.OpEvent:
        t0 = time.monotonic_ns()
        st, res, _ = self._exec(key, ("INCRLIMIT", key, str(delta), str(limit)))
        t1 = time.monotonic_ns()
        if st == "ok":
            tag, arr = res
            if tag == "*" and arr and len(arr) >= 3:
                out = (int(arr[0][1]), int(arr[1][1]), int(arr[2][1]))
            else:
                st, out = "fail", res
        else:
            out = res
        return self._record(thread_id, "INCRLIMIT", key, (delta, limit), st, out, t0, t1)


def run_ssh(ssh_prefix: List[str], host: str, cmd: str, check: bool = True) -> subprocess.CompletedProcess:
    full = ssh_prefix + [host, cmd]
    return subprocess.run(full, capture_output=True, text=True, check=check, timeout=30)


def query_topology(endpoints: Dict[int, Tuple[str, int]]) -> Dict[int, Dict[str, Any]]:
    for _, (h, p) in endpoints.items():
        try:
            c = cq.RespConn(p, host=h, timeout=2.0)
            try:
                tag, val = c.cmd("G0.TOPOLOGY")
            finally:
                c.close()
            if tag == "$" and val:
                return cq.parse_topology(val)
        except OSError:
            continue
    raise RuntimeError("unable to query G0.TOPOLOGY from any node")


def wait_primary_change(
    endpoints: Dict[int, Tuple[str, int]], pid: int, old_primary: int, timeout: float = 15.0
) -> Tuple[int, int]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            topo = query_topology(endpoints)
            if pid in topo and topo[pid]["primary"] != old_primary and topo[pid]["primary"] > 0:
                return topo[pid]["primary"], topo[pid]["epoch"]
        except RuntimeError:
            pass
        time.sleep(0.15)
    raise RuntimeError(f"partition {pid} did not fail over from node {old_primary} within {timeout}s")


def wait_node_in_isr(
    endpoints: Dict[int, Tuple[str, int]], pid: int, node_id: int, timeout: float = 20.0
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            topo = query_topology(endpoints)
            if pid in topo and node_id in topo[pid]["isr"]:
                return
        except RuntimeError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"node {node_id} did not rejoin ISR of partition {pid} within {timeout}s")


def parse_nodes(spec: str) -> Dict[int, Tuple[str, int]]:
    out: Dict[int, Tuple[str, int]] = {}
    for tok in spec.split(","):
        tok = tok.strip()
        if not tok:
            continue
        nid_s, addr = tok.split("=", 1)
        host, port_s = addr.rsplit(":", 1)
        out[int(nid_s)] = (host, int(port_s))
    if len(out) < 3:
        raise ValueError("need at least 3 nodes in --nodes")
    return out


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Multi-host Jepsen chaos runner for live towerd clusters.")
    ap.add_argument("--nodes", required=True, help="Comma-separated ID=IP:PORT list")
    ap.add_argument("--repl-port", type=int, default=7380, help="Replication port on server VMs")
    ap.add_argument("--raft-port", type=int, default=8380, help="Group 0 libraft port on server VMs")
    ap.add_argument("--ssh-cmd", default="ssh -o StrictHostKeyChecking=no -o ConnectTimeout=5", help="SSH command prefix")
    ap.add_argument("--restart-script", default="/tmp/start_towerd.sh", help="Remote script to restart towerd after SIGKILL")
    ap.add_argument("--iface", default="ens4", help="Network interface for tc netem")
    ap.add_argument("--target-pid", type=int, default=-1, help="Partition ID to fault (-1 = auto)")
    ap.add_argument("--seed", type=int, default=20260420, help="Deterministic RNG seed")
    ap.add_argument("--duration", type=float, default=6.0, help="Seconds per fault phase")
    ap.add_argument("--json-out", default="", help="Optional JSON report path")
    args = ap.parse_args(argv)

    endpoints = parse_nodes(args.nodes)
    ssh_prefix = shlex.split(args.ssh_cmd)
    t_start = time.monotonic()
    reports: List[Dict[str, Any]] = []

    topo = query_topology(endpoints)
    g0_leader = 0
    for _, (h, p) in endpoints.items():
        try:
            c = cq.RespConn(p, host=h, timeout=1.5)
            try:
                tag, val = c.cmd("G0.STATUS")
            finally:
                c.close()
            if tag == "$" and val:
                kv = cq.parse_kv(val)
                lid = kv.get("leader") or kv.get("leader_id") or kv.get("raft_leader")
                if lid and lid.isdigit() and int(lid) > 0:
                    g0_leader = int(lid)
                    break
        except OSError:
            continue
    target_pid = (
        args.target_pid
        if args.target_pid >= 0
        else next((pid for pid, info in sorted(topo.items()) if info["primary"] != g0_leader), 0)
    )
    print(f"[multihost_chaos] g0_leader={g0_leader}, target_pid={target_pid} (primary={topo[target_pid]['primary']})", flush=True)
    lo, hi = topo[target_pid]["slots"]
    first_h, first_p = next(iter(endpoints.values()))

    def pick_keys(prefix: str, count: int) -> List[str]:
        out = []
        i = 0
        while len(out) < count and i < 200000:
            k = f"{prefix}:{i}"
            slot = MultiHostClient._crc16_slot(k)
            if lo <= slot <= hi:
                out.append(k)
            i += 1
        return out

    # ------------------------------------------------------------------
    # Scenario A: Multi-host iptables asymmetric partition + LeaderLease
    # ------------------------------------------------------------------
    print("[multihost_chaos] Scenario A: iptables partition + LeaderLease fencing ...", flush=True)
    sa_t0 = time.monotonic()
    rec_a = cq.HistoryRecorder()
    client_a = MultiHostClient(endpoints, rec_a)
    reg_keys_a = pick_keys(f"mhc_a_reg_{args.seed}", 4)
    inc_key_a = pick_keys(f"mhc_a_inc_{args.seed}", 1)[0]
    for k in reg_keys_a:
        assert client_a.op_set(k, "init", 0).status == "ok"

    topo = query_topology(endpoints)
    old_p = topo[target_pid]["primary"]
    old_host, old_port = endpoints[old_p]
    peer_ips = [h for nid, (h, _) in endpoints.items() if nid != old_p]
    ports_csv = f"{old_port},{args.repl_port}"
    drop_cmds = " && ".join(
        f"sudo iptables -I OUTPUT -p tcp -d {ip} -m multiport --dports {ports_csv} -j REJECT --reject-with tcp-reset && "
        f"sudo iptables -I OUTPUT -p tcp -d {ip} -m multiport --sports {ports_csv} -j REJECT --reject-with tcp-reset && "
        f"sudo iptables -I INPUT -p tcp -s {ip} -m multiport --dports {ports_csv} -j REJECT --reject-with tcp-reset && "
        f"sudo iptables -I INPUT -p tcp -s {ip} -m multiport --sports {ports_csv} -j REJECT --reject-with tcp-reset"
        for ip in peer_ips
    )
    heal_cmds = " ; ".join(
        f"sudo iptables -D OUTPUT -p tcp -d {ip} -m multiport --dports {ports_csv} -j REJECT --reject-with tcp-reset 2>/dev/null || true ; "
        f"sudo iptables -D OUTPUT -p tcp -d {ip} -m multiport --sports {ports_csv} -j REJECT --reject-with tcp-reset 2>/dev/null || true ; "
        f"sudo iptables -D INPUT -p tcp -s {ip} -m multiport --dports {ports_csv} -j REJECT --reject-with tcp-reset 2>/dev/null || true ; "
        f"sudo iptables -D INPUT -p tcp -s {ip} -m multiport --sports {ports_csv} -j REJECT --reject-with tcp-reset 2>/dev/null || true"
        for ip in peer_ips
    )

    stop_a = threading.Event()
    def worker_a(tid: int) -> None:
        rng = random.Random(args.seed + 100 + tid)
        seq = 0
        while not stop_a.is_set():
            if tid % 2 == 0:
                client_a.op_set(rng.choice(reg_keys_a), f"a-t{tid}-{seq}", tid)
            else:
                client_a.op_get(rng.choice(reg_keys_a), tid)
            if seq % 3 == 0:
                client_a.op_incrlimit(inc_key_a, 1, 200, tid)
            seq += 1

    threads_a = [threading.Thread(target=worker_a, args=(t,), daemon=True) for t in range(1, 5)]
    for th in threads_a:
        th.start()

    fenced_stale_read = False
    try:
        time.sleep(0.5)
        run_ssh(ssh_prefix, old_host, drop_cmds)
        new_p, new_ep = wait_primary_change(endpoints, target_pid, old_p, timeout=15.0)
        # Wait past LeaderLease (default 500ms-1500ms) and verify isolated old primary fences reads!
        time.sleep(1.5)
        try:
            c = cq.RespConn(old_port, host=old_host, timeout=1.5)
            try:
                tag, val = c.cmd("GET", reg_keys_a[0])
            finally:
                c.close()
            if tag == "-" and ("TRYAGAIN" in str(val) or "MOVED" in str(val)):
                fenced_stale_read = True
        except OSError:
            fenced_stale_read = True
        time.sleep(max(1.0, args.duration / 2.0))
    finally:
        run_ssh(ssh_prefix, old_host, heal_cmds, check=False)
        stop_a.set()
        for th in threads_a:
            th.join(timeout=5.0)

    wait_node_in_isr(endpoints, target_pid, old_p, timeout=20.0)
    client_a.refresh_slots()
    for k in reg_keys_a:
        assert client_a.op_get(k, 0).status == "ok"
    ev_inc_a = client_a.op_get(inc_key_a, 0)
    assert ev_inc_a.status == "ok"
    final_inc_a = int(ev_inc_a.result) if ev_inc_a.result is not None else 0

    events_a = rec_a.snapshot()
    assert fenced_stale_read, "partitioned primary did not fence stale read past LeaderLease!"
    for k in reg_keys_a:
        ok, diag = cq.verify_register_key(k, [e for e in events_a if e.key == k])
        assert ok, f"Scenario A register linearizability failure on {k}: {diag}"
    ok, inc_rep_a, diag = cq.verify_incrlimit_key(inc_key_a, 200, [e for e in events_a if e.key == inc_key_a], final_inc_a)
    assert ok, f"Scenario A INCRLIMIT failure: {diag}"
    reports.append({
        "scenario": "multihost_iptables_partition",
        "status": "PASS",
        "duration_s": round(time.monotonic() - sa_t0, 2),
        "old_primary": old_p,
        "new_primary": new_p,
        "new_epoch": new_ep,
        "fenced_stale_read": fenced_stale_read,
        "total_ops": len(events_a),
        "incrlimit": inc_rep_a,
    })
    print(f"[multihost_chaos] PASS Scenario A ({len(events_a)} ops, failover {old_p}->{new_p} ep={new_ep})", flush=True)

    # ------------------------------------------------------------------
    # Scenario B: Multi-host SIGKILL primary + WatermarkFile auto-catchup
    # ------------------------------------------------------------------
    print("[multihost_chaos] Scenario B: SIGKILL primary + restart WatermarkFile auto-catchup ...", flush=True)
    sb_t0 = time.monotonic()
    rec_b = cq.HistoryRecorder()
    client_b = MultiHostClient(endpoints, rec_b)
    reg_keys_b = pick_keys(f"mhc_b_reg_{args.seed}", 4)
    cas_key_b = pick_keys(f"mhc_b_cas_{args.seed}", 1)[0]
    inc_key_b = pick_keys(f"mhc_b_inc_{args.seed}", 1)[0]
    for k in reg_keys_b:
        assert client_b.op_set(k, "init", 0).status == "ok"
    assert client_b.op_cas(cas_key_b, "0", "cas0", 0).status == "ok"

    topo = query_topology(endpoints)
    kill_p = topo[target_pid]["primary"]
    kill_host, _ = endpoints[kill_p]

    stop_b = threading.Event()
    def worker_b(tid: int) -> None:
        rng = random.Random(args.seed + 200 + tid)
        seq = 0
        while not stop_b.is_set():
            if tid == 1:
                client_b.op_set(rng.choice(reg_keys_b), f"b-t{tid}-{seq}", tid)
            elif tid == 2:
                client_b.op_get(rng.choice(reg_keys_b), tid)
            elif tid == 3:
                gm = client_b.op_getmeta(cas_key_b, tid)
                if gm.status == "ok" and gm.result is not None:
                    client_b.op_cas(cas_key_b, gm.result[1], f"b-cas-{seq}", tid)
            else:
                client_b.op_incrlimit(inc_key_b, rng.choice((1, 2, 3)), 300, tid)
            seq += 1

    threads_b = [threading.Thread(target=worker_b, args=(t,), daemon=True) for t in range(1, 5)]
    for th in threads_b:
        th.start()

    try:
        time.sleep(0.5)
        run_ssh(ssh_prefix, kill_host, "pkill -9 -x towerd || true")
        new_p_b, new_ep_b = wait_primary_change(endpoints, target_pid, kill_p, timeout=15.0)
        time.sleep(1.0)
        run_ssh(ssh_prefix, kill_host, f"bash {shlex.quote(args.restart_script)}")
        wait_node_in_isr(endpoints, target_pid, kill_p, timeout=25.0)
        time.sleep(0.5)
    finally:
        stop_b.set()
        for th in threads_b:
            th.join(timeout=5.0)

    client_b.refresh_slots()
    for k in reg_keys_b:
        ev = client_b.op_get(k, 0)
        assert ev.status == "ok", f"Scenario B final GET failed on {k}: {ev}"
    assert client_b.op_getmeta(cas_key_b, 0).status == "ok"
    ev_inc_b = client_b.op_get(inc_key_b, 0)
    assert ev_inc_b.status == "ok"
    final_inc_b = int(ev_inc_b.result) if ev_inc_b.result is not None else 0

    events_b = rec_b.snapshot()
    for k in reg_keys_b:
        ok, diag = cq.verify_register_key(k, [e for e in events_b if e.key == k])
        assert ok, f"Scenario B register linearizability failure on {k}: {diag}"
    ok, diag = cq.verify_cas_key(cas_key_b, [e for e in events_b if e.key == cas_key_b])
    assert ok, f"Scenario B CAS linearizability failure: {diag}"
    ok, inc_rep_b, diag = cq.verify_incrlimit_key(inc_key_b, 300, [e for e in events_b if e.key == inc_key_b], final_inc_b)
    assert ok, f"Scenario B INCRLIMIT failure: {diag}"
    reports.append({
        "scenario": "multihost_sigkill_catchup",
        "status": "PASS",
        "duration_s": round(time.monotonic() - sb_t0, 2),
        "killed_primary": kill_p,
        "new_primary": new_p_b,
        "new_epoch": new_ep_b,
        "total_ops": len(events_b),
        "incrlimit": inc_rep_b,
    })
    print(f"[multihost_chaos] PASS Scenario B ({len(events_b)} ops, killed={kill_p}->new={new_p_b})", flush=True)

    # ------------------------------------------------------------------
    # Scenario C: Multi-host tc netem 25ms+/-15ms jitter under contended CAS/INCRLIMIT
    # ------------------------------------------------------------------
    print("[multihost_chaos] Scenario C: tc netem 25ms+/-15ms jitter under contended CAS+INCRLIMIT ...", flush=True)
    sc_t0 = time.monotonic()
    rec_c = cq.HistoryRecorder()
    client_c = MultiHostClient(endpoints, rec_c)
    cas_keys_c = pick_keys(f"mhc_c_cas_{args.seed}", 2)
    inc_key_c = pick_keys(f"mhc_c_inc_{args.seed}", 1)[0]
    for k in cas_keys_c:
        assert client_c.op_cas(k, "0", "init", 0).status == "ok"

    topo = query_topology(endpoints)
    jitter_nodes = [endpoints[nid][0] for nid in topo[target_pid]["replicas"]]
    add_netem = f"sudo tc qdisc replace dev {shlex.quote(args.iface)} root netem delay 25ms 15ms"
    del_netem = f"sudo tc qdisc del dev {shlex.quote(args.iface)} root 2>/dev/null || true"

    stop_c = threading.Event()
    def worker_c(tid: int) -> None:
        rng = random.Random(args.seed + 300 + tid)
        seq = 0
        while not stop_c.is_set():
            if tid <= 3:
                k = rng.choice(cas_keys_c)
                gm = client_c.op_getmeta(k, tid)
                if gm.status == "ok" and gm.result is not None:
                    client_c.op_cas(k, gm.result[1], f"c-t{tid}-{seq}", tid)
            else:
                client_c.op_incrlimit(inc_key_c, rng.choice((1, 2, 5)), 250, tid)
            seq += 1

    threads_c = [threading.Thread(target=worker_c, args=(t,), daemon=True) for t in range(1, 6)]
    try:
        for h in jitter_nodes:
            run_ssh(ssh_prefix, h, add_netem, check=False)
        for th in threads_c:
            th.start()
        time.sleep(args.duration)
    finally:
        stop_c.set()
        for th in threads_c:
            th.join(timeout=5.0)
        for h in jitter_nodes:
            run_ssh(ssh_prefix, h, del_netem, check=False)

    for k in cas_keys_c:
        assert client_c.op_getmeta(k, 0).status == "ok"
    ev_inc_c = client_c.op_get(inc_key_c, 0)
    assert ev_inc_c.status == "ok"
    final_inc_c = int(ev_inc_c.result) if ev_inc_c.result is not None else 0

    events_c = rec_c.snapshot()
    for k in cas_keys_c:
        ok, diag = cq.verify_cas_key(k, [e for e in events_c if e.key == k])
        assert ok, f"Scenario C CAS linearizability failure on {k}: {diag}"
    ok, inc_rep_c, diag = cq.verify_incrlimit_key(inc_key_c, 250, [e for e in events_c if e.key == inc_key_c], final_inc_c)
    assert ok, f"Scenario C INCRLIMIT failure: {diag}"
    reports.append({
        "scenario": "multihost_tc_netem_jitter",
        "status": "PASS",
        "duration_s": round(time.monotonic() - sc_t0, 2),
        "total_ops": len(events_c),
        "incrlimit": inc_rep_c,
    })
    print(f"[multihost_chaos] PASS Scenario C ({len(events_c)} ops)", flush=True)

    summary = {
        "status": "PASS",
        "seed": args.seed,
        "total_duration_s": round(time.monotonic() - t_start, 2),
        "scenarios": reports,
    }
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
