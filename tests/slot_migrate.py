#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Live 3-node integration test for automated online slot data migration.

Exercises:
1. 3-node towerd --cluster-mode cluster (--shards 4 --g0-partitions 3 --g0-rf 3).
2. Populating keys across all 16384 CRC16 slots (including both halves of partition 0).
3. Splitting partition 0 (`towerctl cluster split`).
4. Rebalancing the new partition (3) onto another node (`towerctl cluster rebalance`).
5. Migrating slots (`towerctl cluster migrate-slots`) from partition 0 to partition 3.
6. Verifying 100% key preservation, zero errors, source pruning, and post-migration writes.
"""
import re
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
    send_asking = False
    for attempt in range(max_redirects):
        try:
            c = RespConn(target_port, timeout=3.0)
            try:
                if send_asking:
                    ask_tag, ask_val = c.cmd("ASKING")
                    assert ask_tag == "+" and ask_val == "OK", (ask_tag, ask_val)
                    send_asking = False
                tag, val = c.cmd(*args)
            finally:
                c.close()
        except OSError:
            target_port = seed_ports[(attempt + 1) % len(seed_ports)]
            time.sleep(0.08)
            continue
        last_res = (tag, val)
        if tag == "-" and (val.startswith("MOVED ") or val.startswith("ASK ")):
            is_ask = val.startswith("ASK ")
            _, _slot, hostport = val.split()
            next_port = int(hostport.rsplit(":", 1)[1])
            if next_port in seen_ports or next_port == target_port:
                time.sleep(0.05)
            seen_ports.add(target_port)
            target_port = next_port
            send_asking = is_ask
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
    shards=4,
    g0_partitions=3,
    g0_rf=3,
):
    cmd = [
        binary,
        "--file", str(db_path),
        "--port", str(cport),
        "--shards", str(shards),
        "--pages", "4096",
        "--keys", "4096",
        "--reactor",
        "--ring",
        "--config", str(config_path),
        "--repl-node-id", str(node_id),
        "--repl-listen", f"127.0.0.1:{rport}",
        "--repl-host", "127.0.0.1",
        "--cluster-mode",
        "--g0-voters", g0_voters_csv,
        "--g0-voter-id", str(node_id),
        "--g0-partitions", str(g0_partitions),
        "--g0-rf", str(g0_rf),
        "--slot-scheme", "crc16",
        "--auto-failover",
        "--g0-heartbeat-ms", "80",
        "--g0-timeout-ms", "450",
        "--g0-lease-ms", "350",
    ]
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


def run_ctl(ctl_bin, *args, expect_ok=True, timeout=30):
    res = subprocess.run(
        [ctl_bin, *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if expect_ok and res.returncode != 0:
        raise AssertionError(
            f"towerctl {args} failed (rc={res.returncode}):\n"
            f"stdout={res.stdout}\nstderr={res.stderr}"
        )
    return res


def run_test(towerd_bin, towerctl_bin):
    ports = pick_ports(6)
    cports = {i + 1: ports[i] for i in range(3)}
    rports = {i + 1: ports[3 + i] for i in range(3)}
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
            '[namespace.mig]\n'
            'durability = "durable"\n'
            'flush_interval_ms = 10\n'
            'default_ttl = "24h"\n'
        )
        try:
            # 1. Start 3-node cluster with 4 shards per node and 3 initial partitions.
            for nid in (1, 2, 3):
                procs[nid] = start_cluster_node(
                    towerd_bin,
                    root / f"n{nid}.db",
                    cports[nid],
                    rports[nid],
                    nid,
                    g0_voters_csv,
                    cfg,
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
            time.sleep(0.25)

            p0_lo, p0_hi = topo[0]["slots"]
            p0_mid = (p0_lo + p0_hi) // 2
            seed_ports = [cports[1], cports[2], cports[3]]

            # 2. Populate keys across all slots, guaranteeing coverage in both
            # halves of partition 0 ([p0_lo, p0_mid] and [p0_mid+1, p0_hi])
            # as well as partitions 1 and 2.
            expected = {}
            c1 = RespConn(cports[1])
            try:
                counts = {"p0_low": 0, "p0_high": 0, "other": 0}
                for i in range(600):
                    k = f"mig:k:{i}"
                    tag, slot = c1.cmd("CLUSTER", "KEYSLOT", k)
                    assert tag == ":", (tag, slot)
                    if p0_lo <= slot <= p0_mid:
                        bucket = "p0_low"
                    elif p0_mid < slot <= p0_hi:
                        bucket = "p0_high"
                    else:
                        bucket = "other"
                    if counts[bucket] >= 40:
                        continue
                    v = f"val-{i}-slot-{slot}"
                    assert cluster_cmd(seed_ports, "SET", k, v) == ("+", "OK")
                    expected[k] = (v, slot)
                    counts[bucket] += 1
                    if all(c >= 40 for c in counts.values()):
                        break
            finally:
                c1.close()

            assert counts["p0_low"] == 40 and counts["p0_high"] == 40 and counts["other"] == 40, counts
            print(f"1. Populated {len(expected)} keys across slots: {counts}", flush=True)

            # Verify 100% readable before split.
            for k, (v, _slot) in expected.items():
                assert cluster_cmd(seed_ports, "GET", k) == ("$", v), f"pre-split mismatch on {k}"

            # 3. Split partition 0 via `towerctl cluster split`.
            sp = run_ctl(towerctl_bin, "cluster", "split", "127.0.0.1", str(cports[1]), "0")
            assert "split src_part=0 new_part=3" in sp.stdout, sp.stdout

            c1 = RespConn(cports[1])
            try:
                topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
            finally:
                c1.close()
            assert len(topo) == 4 and 3 in topo, topo
            assert topo[0]["slots"] == (p0_lo, p0_mid), topo[0]
            assert topo[3]["slots"] == (p0_mid + 1, p0_hi), topo[3]
            print(f"2. Split partition 0 -> part 0 {topo[0]['slots']}, part 3 {topo[3]['slots']}", flush=True)

            # 4. Rebalance new partition 3 onto a different node than partition 0's primary.
            src_primary = topo[0]["primary"]
            dst_primary = [n for n in topo[3]["isr"] if n != src_primary][0]
            rb = run_ctl(
                towerctl_bin,
                "cluster",
                "rebalance",
                "127.0.0.1",
                str(cports[1]),
                "3",
                str(dst_primary),
            )
            assert f"primary={dst_primary}:0" in rb.stdout, rb.stdout

            # Wait briefly for all nodes to reconcile the new partition 3 placement.
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                c1 = RespConn(cports[1])
                try:
                    topo = parse_topology(c1.cmd("G0.TOPOLOGY")[1])
                finally:
                    c1.close()
                if topo[3]["primary"] == dst_primary:
                    break
                time.sleep(0.05)
            assert topo[3]["primary"] == dst_primary, topo[3]
            time.sleep(0.3)
            print(f"3. Rebalanced partition 3 primary from node {src_primary} -> node {dst_primary}", flush=True)

            # 5. Migrate slots [p0_mid + 1, p0_hi] from partition 0 to partition 3.
            mig_lo, mig_hi = topo[3]["slots"]
            mg = run_ctl(
                towerctl_bin,
                "cluster",
                "migrate-slots",
                "127.0.0.1",
                str(cports[1]),
                "0",
                "3",
                str(mig_lo),
                str(mig_hi),
            )
            print(f"4. migrate-slots output: {mg.stdout.strip()}", flush=True)
            m = re.search(r"imported=(\d+)\s+pruned=(\d+)", mg.stdout)
            assert m is not None, mg.stdout
            imported_cnt = int(m.group(1))
            pruned_cnt = int(m.group(2))
            assert imported_cnt == counts["p0_high"], (imported_cnt, counts["p0_high"])
            assert pruned_cnt == counts["p0_high"], (pruned_cnt, counts["p0_high"])

            # 6. Verify 100% key preservation across all partitions and zero errors.
            for k, (v, _slot) in expected.items():
                got = cluster_cmd(seed_ports, "GET", k)
                assert got == ("$", v), f"post-migration mismatch on {k}: got={got!r} want={v!r}"
            print(f"5. Verified 100% key preservation ({len(expected)}/{len(expected)} keys)", flush=True)

            # 7. Verify migrated keys were pruned from source partition 0.
            src_conn = RespConn(cports[src_primary])
            try:
                tag, frames = src_conn.cmd("TOWER.SLOT.EXPORT", str(mig_lo), str(mig_hi), "0")
                assert tag == "*" and len(frames) == 0, f"expected 0 frames left on src part 0, got {(tag, len(frames))}"
            finally:
                src_conn.close()
            print("6. Verified source partition 0 has 0 remaining keys in migrated slot range", flush=True)

            # 8. Verify new writes to both part 0 and part 3 succeed after migration.
            c1 = RespConn(cports[1])
            try:
                post_p0 = post_p3 = None
                for i in range(5000):
                    k = f"mig:post:{i}"
                    tag, slot = c1.cmd("CLUSTER", "KEYSLOT", k)
                    assert tag == ":"
                    if post_p0 is None and p0_lo <= slot <= p0_mid:
                        post_p0 = k
                    elif post_p3 is None and mig_lo <= slot <= mig_hi:
                        post_p3 = k
                    if post_p0 and post_p3:
                        break
            finally:
                c1.close()
            assert post_p0 and post_p3
            assert cluster_cmd(seed_ports, "SET", post_p0, "post-v0") == ("+", "OK")
            assert cluster_cmd(seed_ports, "SET", post_p3, "post-v3") == ("+", "OK")
            assert cluster_cmd(seed_ports, "GET", post_p0) == ("$", "post-v0")
            assert cluster_cmd(seed_ports, "GET", post_p3) == ("$", "post-v3")
            print("7. Verified post-migration writes and reads on both partitions", flush=True)

            print("PASS: slot_migrate integration test succeeded", flush=True)
        finally:
            for p in procs.values():
                stop_proc(p)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.stderr.write(f"usage: {sys.argv[0]} <towerd> <towerctl>\n")
        sys.exit(2)
    run_test(sys.argv[1], sys.argv[2])
