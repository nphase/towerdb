#!/usr/bin/env python3
"""Jepsen-style chaos & linearizability qualification harness for towerd --cluster-mode.

Architecture:
  1. ChaosProxy: pure-stdlib asynchronous multi-connection TCP fault-injection proxy
     (selectors + threading) sitting in front of cluster replication ports and Group 0
     voter RPC paths without requiring root or iptables. Supports live per-(src, dst)
     asymmetric partitions (blackhole A->B while keeping B->A open), full node
     isolation, byte-order-preserving packet delay/jitter, and abrupt TCP RST resets.
  2. Concurrent Workload & History Recorder: multi-threaded Redis Cluster smart client
     running durable SET, GET, GETMETA, CAS, and INCRLIMIT operations while recording
     exact (op_id, invoke_ns, complete_ns, op, key, arg, status, result) histories.
  3. Independent Wing & Gong Linearizability & Invariant Checker:
     - Zero lost acknowledged durable writes across SIGKILL, G0.REBALANCE, partitions.
     - Zero stale reads past LeaderLease (explicit lease-expiry fence + linearizability).
     - Zero split-brain INCRLIMIT over-allocations (sum(accepted) <= limit, final == sum).
     - Strict CAS atomicity & per-key register linearizability (Wing & Gong DFS with
       quiescent-point decomposition and conservative indeterminate-write modeling).

Fault scenarios:
  - Scenario 1 (asymmetric_partition): Asymmetric partition & LeaderLease fencing.
  - Scenario 2 (sigkill_rebalance): SIGKILL storm during active G0.REBALANCE & restarts.
  - Scenario 3 (jitter_resets): 10-60 ms replication jitter + periodic TCP RST under
    concurrent contended CAS + INCRLIMIT.
"""

from __future__ import annotations

import argparse
import collections
import dataclasses
import errno
import json
import os
import random
import selectors
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


# ---------------------------------------------------------------------------
# RESP2 wire helpers & lightweight client
# ---------------------------------------------------------------------------

def pick_ports(count: int) -> List[int]:
    socks = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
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
        b = p if isinstance(p, bytes) else str(p).encode()
        out.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
    return b"".join(out)


class RespConn:
    def __init__(self, port: int, host: str = "127.0.0.1", timeout: float = 2.0):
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
        if not line:
            raise ConnectionError("empty RESP line")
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


def wait_ready(port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            c = RespConn(port, timeout=1.0)
            try:
                tag, val = c.cmd("PING")
            finally:
                c.close()
            if tag == "+" and val == "PONG":
                return
        except OSError:
            time.sleep(0.04)
    raise RuntimeError(f"towerd on port {port} did not become ready within {timeout}s")


def find_keys_for_partition(
    port: int, lo: int, hi: int, count: int, prefix: str
) -> List[Tuple[str, int]]:
    out: List[Tuple[str, int]] = []
    c = RespConn(port, timeout=3.0)
    try:
        i = 0
        while len(out) < count and i < 100000:
            k = f"{prefix}:{i}"
            tag, slot = c.cmd("CLUSTER", "KEYSLOT", k)
            if tag == ":" and lo <= slot <= hi:
                out.append((k, slot))
            i += 1
    finally:
        c.close()
    if len(out) < count:
        raise RuntimeError(f"could only find {len(out)}/{count} keys in slots {lo}-{hi}")
    return out


# ---------------------------------------------------------------------------
# Asynchronous TCP Fault-Injection Proxy (ChaosProxy)
# ---------------------------------------------------------------------------

@dataclasses.dataclass
class FaultRule:
    drop: bool = False
    delay_ms: float = 0.0
    jitter_ms: float = 0.0


class _ProxyListener:
    def __init__(
        self,
        sock: socket.socket,
        proxy_port: int,
        channel: str,
        dst_node: int,
        target_port: int,
        src_node: Optional[int] = None,
    ):
        self.sock = sock
        self.proxy_port = proxy_port
        self.channel = channel  # "repl" or "g0"
        self.src_node = src_node  # known immediately for "g0", learned from hello for "repl"
        self.dst_node = dst_node
        self.target_port = target_port


class _ProxyConn:
    def __init__(
        self,
        client_sock: socket.socket,
        server_sock: socket.socket,
        channel: str,
        src_node: Optional[int],
        dst_node: int,
    ):
        self.client_sock = client_sock
        self.server_sock = server_sock
        self.channel = channel
        self.src_node = src_node
        self.dst_node = dst_node
        self.server_connecting = True
        self.hello_buf = bytearray() if (channel == "repl" and src_node is None) else None
        # Pending delayed chunks: deque of (deliver_at_monotonic, bytes)
        self.c2s_delayed: collections.deque[Tuple[float, bytes]] = collections.deque()
        self.s2c_delayed: collections.deque[Tuple[float, bytes]] = collections.deque()
        # Ready-to-write byte buffers
        self.to_server = bytearray()
        self.to_client = bytearray()
        self.c2s_last_deliver = 0.0
        self.s2c_last_deliver = 0.0
        self.had_drop = False
        self.closed = False


class ChaosProxy:
    """Asynchronous multi-connection TCP fault-injection proxy using selectors."""

    def __init__(self, seed: int = 42):
        self._rng = random.Random(seed)
        self._sel = selectors.DefaultSelector()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._wake_r, self._wake_w = socket.socketpair()
        self._wake_r.setblocking(False)
        self._wake_w.setblocking(False)
        self._sel.register(self._wake_r, selectors.EVENT_READ, ("wake", None))

        self._listeners: Dict[int, _ProxyListener] = {}
        self._conns: Set[_ProxyConn] = set()
        # Rules keyed by (src_node, dst_node, channel) where channel is "repl", "g0", or "all"
        self._rules: Dict[Tuple[int, int, str], FaultRule] = {}
        self._pending_actions: collections.deque[Tuple[str, Any]] = collections.deque()

        # Telemetry
        self.connections_accepted = 0
        self.bytes_forwarded = 0
        self.bytes_dropped = 0
        self.chunks_delayed = 0
        self.resets_injected = 0

        self._thread = threading.Thread(target=self._run, name="ChaosProxy", daemon=True)
        self._thread.start()

    def _wake(self) -> None:
        try:
            self._wake_w.send(b"\x01")
        except OSError:
            pass

    def _create_listener(
        self, channel: str, dst_node: int, target_port: int, src_node: Optional[int]
    ) -> int:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", 0))
        s.listen(128)
        s.setblocking(False)
        port = s.getsockname()[1]
        listener = _ProxyListener(s, port, channel, dst_node, target_port, src_node=src_node)
        with self._lock:
            self._pending_actions.append(("add_listener", listener))
        self._wake()
        return port

    def add_repl_listener(self, dst_node: int, real_rport: int) -> int:
        return self._create_listener("repl", dst_node, real_rport, src_node=None)

    def add_g0_listener(self, src_node: int, dst_voter: int, real_cport: int) -> int:
        return self._create_listener("g0", dst_voter, real_cport, src_node=src_node)

    def set_rule(
        self,
        src_node: int,
        dst_node: int,
        *,
        drop: bool = False,
        delay_ms: float = 0.0,
        jitter_ms: float = 0.0,
        channel: str = "all",
    ) -> None:
        rule = FaultRule(drop=drop, delay_ms=delay_ms, jitter_ms=jitter_ms)
        with self._lock:
            self._rules[(src_node, dst_node, channel)] = rule
        self._wake()

    def clear_rule(self, src_node: int, dst_node: int, channel: str = "all") -> None:
        with self._lock:
            self._rules.pop((src_node, dst_node, channel), None)
            self._pending_actions.append(("close_dropped", (src_node, dst_node, channel)))
        self._wake()

    def isolate_node(
        self,
        node_id: int,
        all_nodes: Sequence[int],
        *,
        asymmetric_outbound_only: bool = False,
    ) -> None:
        """Partition `node_id` from peers and Group 0 voters.

        When `asymmetric_outbound_only=True`:
          - Drops `node_id -> peer` on replication (while keeping `peer -> node_id` open!).
          - Drops `node_id -> peer` on Group 0 RPCs (blocking heartbeats & lease renewals).
        """
        with self._lock:
            for other in all_nodes:
                if other == node_id:
                    continue
                self._rules[(node_id, other, "repl")] = FaultRule(drop=True)
                self._rules[(node_id, other, "g0")] = FaultRule(drop=True)
                if not asymmetric_outbound_only:
                    self._rules[(other, node_id, "repl")] = FaultRule(drop=True)
                    self._rules[(other, node_id, "g0")] = FaultRule(drop=True)
        self._wake()

    def heal_all(self) -> None:
        with self._lock:
            self._rules.clear()
            self._pending_actions.append(("close_all_dropped", None))
        self._wake()

    def reset_pair(self, src_node: int, dst_node: int, channel: str = "repl") -> None:
        with self._lock:
            self._pending_actions.append(("reset_pair", (src_node, dst_node, channel)))
        self._wake()

    def reset_all(self, channel: str = "repl") -> None:
        with self._lock:
            self._pending_actions.append(("reset_all", channel))
        self._wake()

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "connections_accepted": self.connections_accepted,
                "bytes_forwarded": self.bytes_forwarded,
                "bytes_dropped": self.bytes_dropped,
                "chunks_delayed": self.chunks_delayed,
                "resets_injected": self.resets_injected,
                "active_connections": len(self._conns),
            }

    def close(self) -> None:
        self._stop.set()
        self._wake()
        self._thread.join(timeout=5.0)
        for sock in (self._wake_r, self._wake_w):
            try:
                sock.close()
            except OSError:
                pass
        try:
            self._sel.close()
        except OSError:
            pass

    def _lookup_rule_locked(
        self, src_node: Optional[int], dst_node: int, channel: str
    ) -> Optional[FaultRule]:
        if src_node is None:
            return None
        r = self._rules.get((src_node, dst_node, channel))
        if r is not None:
            return r
        return self._rules.get((src_node, dst_node, "all"))

    def _close_conn(self, conn: _ProxyConn, rst: bool = False) -> None:
        if conn.closed:
            return
        conn.closed = True
        self._conns.discard(conn)
        for s in (conn.client_sock, conn.server_sock):
            try:
                self._sel.unregister(s)
            except (KeyError, ValueError, OSError):
                pass
            if rst:
                try:
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                except OSError:
                    pass
            try:
                s.close()
            except OSError:
                pass
        if rst:
            with self._lock:
                self.resets_injected += 1

    def _update_interest(self, conn: _ProxyConn) -> None:
        if conn.closed:
            return
        c_ev = selectors.EVENT_READ
        if conn.to_client:
            c_ev |= selectors.EVENT_WRITE
        s_ev = selectors.EVENT_READ
        if conn.server_connecting or conn.to_server:
            s_ev |= selectors.EVENT_WRITE
        try:
            self._sel.modify(conn.client_sock, c_ev, ("client", conn))
            self._sel.modify(conn.server_sock, s_ev, ("server", conn))
        except (KeyError, ValueError, OSError):
            self._close_conn(conn)

    def _accept_one(self, listener: _ProxyListener) -> None:
        while True:
            try:
                csock, _ = listener.sock.accept()
            except BlockingIOError:
                return
            except OSError:
                return
            csock.setblocking(False)
            try:
                csock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

            ssock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            ssock.setblocking(False)
            try:
                ssock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

            err = ssock.connect_ex(("127.0.0.1", listener.target_port))
            if err not in (0, errno.EINPROGRESS, errno.EWOULDBLOCK):
                csock.close()
                ssock.close()
                continue

            conn = _ProxyConn(
                csock, ssock, listener.channel, listener.src_node, listener.dst_node
            )
            conn.server_connecting = err != 0
            self._conns.add(conn)
            with self._lock:
                self.connections_accepted += 1
            self._sel.register(csock, selectors.EVENT_READ, ("client", conn))
            s_ev = selectors.EVENT_WRITE if conn.server_connecting else selectors.EVENT_READ
            self._sel.register(ssock, s_ev, ("server", conn))

    def _enqueue_c2s(self, conn: _ProxyConn, data: bytes, now: float) -> None:
        if not data:
            return
        with self._lock:
            rule = self._lookup_rule_locked(conn.src_node, conn.dst_node, conn.channel)
            if rule and rule.drop:
                conn.had_drop = True
                self.bytes_dropped += len(data)
                return
            delay_ms = rule.delay_ms if rule else 0.0
            jitter_ms = rule.jitter_ms if rule else 0.0
        if delay_ms > 0.0 or jitter_ms > 0.0:
            d = (delay_ms + self._rng.uniform(0.0, jitter_ms)) / 1000.0
            deliver_at = max(conn.c2s_last_deliver, now + d)
            conn.c2s_last_deliver = deliver_at
            conn.c2s_delayed.append((deliver_at, data))
            with self._lock:
                self.chunks_delayed += 1
        else:
            conn.to_server.extend(data)

    def _enqueue_s2c(self, conn: _ProxyConn, data: bytes, now: float) -> None:
        if not data:
            return
        with self._lock:
            rule = self._lookup_rule_locked(conn.dst_node, conn.src_node or 0, conn.channel)
            if rule and rule.drop:
                conn.had_drop = True
                self.bytes_dropped += len(data)
                return
            delay_ms = rule.delay_ms if rule else 0.0
            jitter_ms = rule.jitter_ms if rule else 0.0
        if delay_ms > 0.0 or jitter_ms > 0.0:
            d = (delay_ms + self._rng.uniform(0.0, jitter_ms)) / 1000.0
            deliver_at = max(conn.s2c_last_deliver, now + d)
            conn.s2c_last_deliver = deliver_at
            conn.s2c_delayed.append((deliver_at, data))
            with self._lock:
                self.chunks_delayed += 1
        else:
            conn.to_client.extend(data)

    def _handle_client(self, conn: _ProxyConn, mask: int, now: float) -> None:
        if mask & selectors.EVENT_READ:
            try:
                chunk = conn.client_sock.recv(65536)
            except BlockingIOError:
                chunk = None
            except OSError:
                self._close_conn(conn)
                return
            if chunk == b"":
                self._close_conn(conn)
                return
            if chunk:
                if conn.hello_buf is not None:
                    conn.hello_buf.extend(chunk)
                    if len(conn.hello_buf) >= 9:
                        # ReplWireType::hello = 1, len = 4 (LE), self_id (LE)
                        wtype = conn.hello_buf[0]
                        wlen = struct.unpack_from("<I", conn.hello_buf, 1)[0]
                        if wtype == 1 and wlen == 4:
                            conn.src_node = struct.unpack_from("<I", conn.hello_buf, 5)[0]
                        raw = bytes(conn.hello_buf)
                        conn.hello_buf = None
                        self._enqueue_c2s(conn, raw, now)
                else:
                    self._enqueue_c2s(conn, chunk, now)
        if not conn.closed and (mask & selectors.EVENT_WRITE) and conn.to_client:
            try:
                sent = conn.client_sock.send(conn.to_client)
            except BlockingIOError:
                sent = 0
            except OSError:
                self._close_conn(conn)
                return
            if sent > 0:
                del conn.to_client[:sent]
                with self._lock:
                    self.bytes_forwarded += sent
        self._update_interest(conn)

    def _handle_server(self, conn: _ProxyConn, mask: int, now: float) -> None:
        if conn.server_connecting and (mask & selectors.EVENT_WRITE):
            err = conn.server_sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
            if err != 0:
                self._close_conn(conn)
                return
            conn.server_connecting = False
        if not conn.closed and (mask & selectors.EVENT_READ):
            try:
                chunk = conn.server_sock.recv(65536)
            except BlockingIOError:
                chunk = None
            except OSError:
                self._close_conn(conn)
                return
            if chunk == b"":
                self._close_conn(conn)
                return
            if chunk:
                self._enqueue_s2c(conn, chunk, now)
        if (
            not conn.closed
            and not conn.server_connecting
            and (mask & selectors.EVENT_WRITE)
            and conn.to_server
        ):
            try:
                sent = conn.server_sock.send(conn.to_server)
            except BlockingIOError:
                sent = 0
            except OSError:
                self._close_conn(conn)
                return
            if sent > 0:
                del conn.to_server[:sent]
                with self._lock:
                    self.bytes_forwarded += sent
        self._update_interest(conn)

    def _process_actions(self) -> None:
        with self._lock:
            actions = list(self._pending_actions)
            self._pending_actions.clear()
        for kind, arg in actions:
            if kind == "add_listener":
                listener: _ProxyListener = arg
                self._listeners[listener.proxy_port] = listener
                self._sel.register(listener.sock, selectors.EVENT_READ, ("accept", listener))
            elif kind == "reset_pair":
                src, dst, ch = arg
                for c in list(self._conns):
                    if (ch == "all" or c.channel == ch) and (
                        (c.src_node == src and c.dst_node == dst)
                        or (c.src_node == dst and c.dst_node == src)
                    ):
                        self._close_conn(c, rst=True)
            elif kind == "reset_all":
                ch = arg
                for c in list(self._conns):
                    if ch == "all" or c.channel == ch:
                        self._close_conn(c, rst=True)
            elif kind == "close_dropped":
                src, dst, ch = arg
                for c in list(self._conns):
                    if c.had_drop and (ch == "all" or c.channel == ch):
                        if (c.src_node == src and c.dst_node == dst) or (
                            c.src_node == dst and c.dst_node == src
                        ):
                            self._close_conn(c, rst=True)
            elif kind == "close_all_dropped":
                for c in list(self._conns):
                    if c.had_drop:
                        self._close_conn(c, rst=True)

    def _flush_delayed(self, now: float) -> float:
        next_wake = 0.05
        for c in list(self._conns):
            changed = False
            while c.c2s_delayed and c.c2s_delayed[0][0] <= now:
                _, data = c.c2s_delayed.popleft()
                c.to_server.extend(data)
                changed = True
            while c.s2c_delayed and c.s2c_delayed[0][0] <= now:
                _, data = c.s2c_delayed.popleft()
                c.to_client.extend(data)
                changed = True
            if changed:
                self._update_interest(c)
            if c.c2s_delayed:
                next_wake = min(next_wake, max(0.001, c.c2s_delayed[0][0] - now))
            if c.s2c_delayed:
                next_wake = min(next_wake, max(0.001, c.s2c_delayed[0][0] - now))
        return next_wake

    def _run(self) -> None:
        try:
            while not self._stop.is_set():
                self._process_actions()
                now = time.monotonic()
                timeout = self._flush_delayed(now)
                events = self._sel.select(timeout=timeout)
                now = time.monotonic()
                for key, mask in events:
                    kind, obj = key.data
                    if kind == "wake":
                        try:
                            self._wake_r.recv(4096)
                        except OSError:
                            pass
                    elif kind == "accept":
                        self._accept_one(obj)
                    elif kind == "client":
                        if not obj.closed:
                            self._handle_client(obj, mask, now)
                    elif kind == "server":
                        if not obj.closed:
                            self._handle_server(obj, mask, now)
        finally:
            for c in list(self._conns):
                self._close_conn(c)
            for listener in self._listeners.values():
                try:
                    self._sel.unregister(listener.sock)
                except (KeyError, ValueError, OSError):
                    pass
                try:
                    listener.sock.close()
                except OSError:
                    pass
            self._listeners.clear()


# ---------------------------------------------------------------------------
# History Recorder & Redis Cluster Smart Client
# ---------------------------------------------------------------------------

@dataclasses.dataclass
class OpEvent:
    op_id: int
    thread_id: int
    invoke_ns: int
    complete_ns: int
    op: str          # "SET", "GET", "GETMETA", "CAS", "INCRLIMIT"
    key: str
    arg: Any
    status: str      # "ok", "fail", "unknown"
    result: Any
    target_node: int = 0
    error: str = ""


class HistoryRecorder:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next_id = 1
        self.events: List[OpEvent] = []

    def alloc_id(self) -> int:
        with self._lock:
            oid = self._next_id
            self._next_id += 1
            return oid

    def record(self, ev: OpEvent) -> None:
        with self._lock:
            self.events.append(ev)

    def snapshot(self) -> List[OpEvent]:
        with self._lock:
            return list(self.events)


class ClusterSmartClient:
    """Thread-safe Redis Cluster client with -MOVED routing and history recording."""

    def __init__(
        self,
        node_ports: Dict[int, int],
        recorder: HistoryRecorder,
        timeout: float = 1.8,
    ):
        self.node_ports = dict(node_ports)
        self.port_to_node = {p: nid for nid, p in node_ports.items()}
        self.recorder = recorder
        self.timeout = timeout
        self._lock = threading.Lock()
        self._key_hint: Dict[str, int] = {}
        self._excluded_nodes: Set[int] = set()

    def set_excluded_nodes(self, nodes: Sequence[int]) -> None:
        with self._lock:
            self._excluded_nodes = set(nodes)

    def _candidate_nodes(self, key: str) -> List[int]:
        with self._lock:
            hint = self._key_hint.get(key)
            excl = set(self._excluded_nodes)
        all_nids = [n for n in sorted(self.node_ports) if n not in excl]
        if not all_nids:
            all_nids = sorted(self.node_ports)
        if hint in all_nids:
            return [hint] + [n for n in all_nids if n != hint]
        return all_nids

    def _update_hint(self, key: str, node_id: int) -> None:
        with self._lock:
            self._key_hint[key] = node_id

    def _exec_routed(
        self, key: str, cmd_parts: Sequence[Any], mutating: bool, max_hops: int = 8
    ) -> Tuple[str, Any, int, str]:
        """Execute a keyed command following -MOVED.

        Returns (status, parsed_resp_or_none, node_id, error_str).
        For mutating ops, any socket error / timeout / TRYAGAIN after sending is
        conservatively marked "unknown" (indeterminate).
        """
        candidates = self._candidate_nodes(key)
        target_nid = candidates[0]
        last_err = ""
        sent_to_primary = False
        for hop in range(max_hops):
            port = self.node_ports[target_nid]
            try:
                c = RespConn(port, timeout=self.timeout)
                try:
                    tag, val = c.cmd(*cmd_parts)
                finally:
                    c.close()
            except OSError as exc:
                last_err = f"socket:{exc}"
                if mutating:
                    return "unknown", None, target_nid, last_err
                candidates = self._candidate_nodes(key)
                target_nid = candidates[(hop + 1) % len(candidates)]
                continue

            if tag == "-" and isinstance(val, str) and val.startswith("MOVED "):
                parts = val.split()
                if len(parts) >= 3 and ":" in parts[2]:
                    redir_port = int(parts[2].rsplit(":", 1)[1])
                    redir_nid = self.port_to_node.get(redir_port)
                    if redir_nid is not None:
                        self._update_hint(key, redir_nid)
                        target_nid = redir_nid
                        continue
                last_err = val
                return "fail", None, target_nid, last_err

            if tag == "-" and isinstance(val, str) and val.startswith("TRYAGAIN"):
                last_err = val
                # If a mutating command got TRYAGAIN from a primary that stepped down
                # mid-replication, it may have taken effect on the new primary!
                if mutating and (
                    "stepped down" in val or "epoch changed" in val or sent_to_primary
                ):
                    return "unknown", None, target_nid, last_err
                # If we haven't tried another node yet, try round-robin briefly
                if mutating:
                    return "unknown", None, target_nid, last_err
                return "fail", None, target_nid, last_err

            if tag == "-":
                return "fail", None, target_nid, str(val)

            self._update_hint(key, target_nid)
            return "ok", (tag, val), target_nid, ""

        return ("unknown" if mutating else "fail"), None, target_nid, last_err

    def op_set(self, key: str, value: str, thread_id: int = 0) -> OpEvent:
        oid = self.recorder.alloc_id()
        t0 = time.monotonic_ns()
        status, resp, nid, err = self._exec_routed(key, ("SET", key, value), mutating=True)
        t1 = time.monotonic_ns()
        res = None
        if status == "ok":
            if resp == ("+", "OK"):
                res = "OK"
            else:
                status = "fail"
                err = f"unexpected SET reply: {resp!r}"
        ev = OpEvent(oid, thread_id, t0, t1, "SET", key, value, status, res, nid, err)
        self.recorder.record(ev)
        return ev

    def op_get(
        self, key: str, thread_id: int = 0, direct_node: Optional[int] = None
    ) -> OpEvent:
        oid = self.recorder.alloc_id()
        t0 = time.monotonic_ns()
        if direct_node is not None:
            port = self.node_ports[direct_node]
            try:
                c = RespConn(port, timeout=self.timeout)
                try:
                    tag, val = c.cmd("GET", key)
                finally:
                    c.close()
                if tag == "$":
                    status, res, err = "ok", val, ""
                else:
                    status, res, err = "fail", None, f"{tag}{val}"
            except OSError as exc:
                status, res, err = "fail", None, f"socket:{exc}"
            nid = direct_node
        else:
            status, resp, nid, err = self._exec_routed(key, ("GET", key), mutating=False)
            res = resp[1] if (status == "ok" and resp is not None) else None
        t1 = time.monotonic_ns()
        ev = OpEvent(oid, thread_id, t0, t1, "GET", key, None, status, res, nid, err)
        self.recorder.record(ev)
        return ev

    def op_set_direct(
        self, key: str, value: str, direct_node: int, thread_id: int = 0
    ) -> OpEvent:
        oid = self.recorder.alloc_id()
        t0 = time.monotonic_ns()
        port = self.node_ports[direct_node]
        try:
            c = RespConn(port, timeout=self.timeout)
            try:
                tag, val = c.cmd("SET", key, value)
            finally:
                c.close()
            if tag == "+" and val == "OK":
                status, res, err = "ok", "OK", ""
            elif tag == "-" and isinstance(val, str) and (
                "MOVED " in val or "temporarily unavailable" in val or "lease" in val.lower()
            ):
                status, res, err = "fail", None, val
            else:
                status, res, err = "unknown", None, f"{tag}{val}"
        except OSError as exc:
            status, res, err = "unknown", None, f"socket:{exc}"
        t1 = time.monotonic_ns()
        ev = OpEvent(oid, thread_id, t0, t1, "SET", key, value, status, res, direct_node, err)
        self.recorder.record(ev)
        return ev

    def op_getmeta(self, key: str, thread_id: int = 0) -> OpEvent:
        oid = self.recorder.alloc_id()
        t0 = time.monotonic_ns()
        status, resp, nid, err = self._exec_routed(key, ("GETMETA", key), mutating=False)
        t1 = time.monotonic_ns()
        res = None
        if status == "ok" and resp is not None:
            tag, val = resp
            if tag == "$" and val is None:
                res = (None, "0")
            elif tag == "*" and isinstance(val, list) and len(val) >= 3:
                res = (val[0][1], str(val[2][1]))
            else:
                status = "fail"
                err = f"unexpected GETMETA reply: {resp!r}"
        ev = OpEvent(oid, thread_id, t0, t1, "GETMETA", key, None, status, res, nid, err)
        self.recorder.record(ev)
        return ev

    def op_cas(
        self, key: str, expected_ver: str, new_value: str, thread_id: int = 0
    ) -> OpEvent:
        oid = self.recorder.alloc_id()
        t0 = time.monotonic_ns()
        status, resp, nid, err = self._exec_routed(
            key, ("CAS", key, expected_ver, new_value), mutating=True
        )
        t1 = time.monotonic_ns()
        res = None
        if status == "ok" and resp is not None:
            tag, val = resp
            if tag == "*" and isinstance(val, list) and len(val) == 2:
                res = (int(val[0][1]), str(val[1][1]))
            else:
                status = "fail"
                err = f"unexpected CAS reply: {resp!r}"
        ev = OpEvent(
            oid,
            thread_id,
            t0,
            t1,
            "CAS",
            key,
            (expected_ver, new_value),
            status,
            res,
            nid,
            err,
        )
        self.recorder.record(ev)
        return ev

    def op_incrlimit(
        self,
        key: str,
        delta: int,
        limit: int,
        ttl_ms: int = 60000,
        thread_id: int = 0,
    ) -> OpEvent:
        oid = self.recorder.alloc_id()
        t0 = time.monotonic_ns()
        status, resp, nid, err = self._exec_routed(
            key,
            ("INCRLIMIT", key, str(delta), str(limit), "PX", str(ttl_ms)),
            mutating=True,
        )
        t1 = time.monotonic_ns()
        res = None
        if status == "ok" and resp is not None:
            tag, val = resp
            if tag == "*" and isinstance(val, list) and len(val) == 3:
                res = (int(val[0][1]), int(val[1][1]), int(val[2][1]))
            else:
                status = "fail"
                err = f"unexpected INCRLIMIT reply: {resp!r}"
        ev = OpEvent(
            oid,
            thread_id,
            t0,
            t1,
            "INCRLIMIT",
            key,
            (delta, limit, ttl_ms),
            status,
            res,
            nid,
            err,
        )
        self.recorder.record(ev)
        return ev


# ---------------------------------------------------------------------------
# Independent Wing & Gong Linearizability & Invariant Checker
# ---------------------------------------------------------------------------

def _split_quiescent_segments(ops: List[OpEvent]) -> List[List[OpEvent]]:
    """Decompose a per-key history into independent segments at quiescent boundaries."""
    if not ops:
        return []
    ordered = sorted(ops, key=lambda e: (e.invoke_ns, e.complete_ns, e.op_id))
    segments: List[List[OpEvent]] = []
    cur: List[OpEvent] = [ordered[0]]
    max_end = ordered[0].complete_ns
    for ev in ordered[1:]:
        if ev.invoke_ns > max_end:
            segments.append(cur)
            cur = [ev]
            max_end = ev.complete_ns
        else:
            cur.append(ev)
            if ev.complete_ns > max_end:
                max_end = ev.complete_ns
    segments.append(cur)
    return segments


def _check_register_segment_wing_gong(
    seg: List[OpEvent], initial_state: Optional[str]
) -> Tuple[bool, Set[Optional[str]], str]:
    """Wing & Gong minimal-operation DFS for a SET/GET register segment.

    Every SET carries a unique value. Required ops (ok GET, ok SET) MUST all be
    linearized; optional ops (unknown SET whose value was observed) MAY be
    linearized at most once in their [invoke_ns, complete_ns] interval.

    Returns (linearizable, reachable_end_states, diagnostic).
    """
    n = len(seg)
    required_mask = 0
    for i, ev in enumerate(seg):
        if ev.status == "ok":
            required_mask |= 1 << i

    visited: Set[Tuple[int, Optional[str]]] = set()
    end_states: Set[Optional[str]] = set()
    steps = 0
    max_steps = 250000

    # Precompute arrays for speed
    invokes = [e.invoke_ns for e in seg]
    completes = [e.complete_ns for e in seg]
    ops_kind = [e.op for e in seg]
    args = [e.arg for e in seg]
    results = [e.result for e in seg]
    is_req = [e.status == "ok" for e in seg]

    def dfs(done: int, state: Optional[str]) -> None:
        nonlocal steps
        key = (done, state)
        if key in visited:
            return
        visited.add(key)
        steps += 1
        if steps > max_steps:
            return

        if (done & required_mask) == required_mask:
            end_states.add(state)
            # Also explore any remaining optional (indeterminate) writes that
            # could have taken effect before the quiescent boundary.
            for i in range(n):
                if not (done & (1 << i)) and not is_req[i] and ops_kind[i] == "SET":
                    dfs(done | (1 << i), args[i])
            return

        # Compute min(complete_ns) over all remaining REQUIRED operations.
        # Any operation linearized next must have invoke_ns <= min_req_complete!
        min_req_complete = 1 << 63
        for i in range(n):
            if is_req[i] and not (done & (1 << i)):
                c = completes[i]
                if c < min_req_complete:
                    min_req_complete = c

        # Heuristic order: prefer matching GETs first (zero state change, shrinks frontier),
        # then required SETs, then optional SETs.
        candidates_read: List[int] = []
        candidates_write_req: List[int] = []
        candidates_write_opt: List[int] = []
        for i in range(n):
            if done & (1 << i):
                continue
            if invokes[i] > min_req_complete:
                continue
            if ops_kind[i] == "GET":
                if results[i] == state:
                    candidates_read.append(i)
            else:  # SET
                if is_req[i]:
                    candidates_write_req.append(i)
                else:
                    candidates_write_opt.append(i)

        for i in candidates_read:
            dfs(done | (1 << i), state)
        for i in candidates_write_req:
            dfs(done | (1 << i), args[i])
        for i in candidates_write_opt:
            dfs(done | (1 << i), args[i])

    dfs(0, initial_state)
    if end_states:
        return True, end_states, ""
    if steps > max_steps:
        return False, set(), f"Wing & Gong search exceeded {max_steps} steps on segment of {n} ops"
    return (
        False,
        set(),
        f"non-linearizable register segment ({n} ops, initial_state={initial_state!r}): "
        + ", ".join(
            f"#{e.op_id}:{e.op}({e.arg if e.op == 'SET' else ''})->{e.result}[{e.status}]"
            for e in seg[:12]
        ),
    )


def verify_register_key(key: str, events: List[OpEvent]) -> Tuple[bool, str]:
    """Verify per-key SET/GET history for linearizability & zero lost writes."""
    # Filter to relevant events: ok GET, ok SET, and unknown SET whose value was observed.
    observed_vals: Set[Optional[str]] = {
        e.result for e in events if e.op == "GET" and e.status == "ok"
    }
    relevant: List[OpEvent] = []
    for e in events:
        if e.op == "GET" and e.status == "ok":
            relevant.append(e)
        elif e.op == "SET" and e.status == "ok":
            relevant.append(e)
        elif e.op == "SET" and e.status == "unknown" and e.arg in observed_vals:
            relevant.append(e)

    if not relevant:
        return True, ""

    # Explicit sanity check: every non-None value observed by a GET must come from a
    # SET (ok or unknown) that was invoked before the GET completed!
    set_by_val: Dict[str, OpEvent] = {
        e.arg: e for e in events if e.op == "SET" and e.status in ("ok", "unknown")
    }
    for e in relevant:
        if e.op == "GET" and e.result is not None:
            writer = set_by_val.get(e.result)
            if writer is None:
                return (
                    False,
                    f"key={key}: GET #{e.op_id} observed phantom value {e.result!r} never written",
                )
            if writer.invoke_ns > e.complete_ns:
                return (
                    False,
                    f"key={key}: GET #{e.op_id} observed future value {e.result!r} "
                    f"(written by #{writer.op_id} after GET completed)",
                )

    segments = _split_quiescent_segments(relevant)
    possible_states: Set[Optional[str]] = {None}
    for seg_idx, seg in enumerate(segments):
        next_states: Set[Optional[str]] = set()
        last_diag = ""
        for st in possible_states:
            ok, ends, diag = _check_register_segment_wing_gong(seg, st)
            if ok:
                next_states.update(ends)
            else:
                last_diag = diag
        if not next_states:
            return False, f"key={key} segment {seg_idx}: {last_diag}"
        possible_states = next_states

    return True, ""


def _check_cas_segment_wing_gong(
    seg: List[OpEvent],
    initial_state: Tuple[Optional[str], str],
    ver_of_val: Dict[str, str],
) -> Tuple[bool, Set[Tuple[Optional[str], str]], str]:
    """Wing & Gong minimal-operation DFS for a GETMETA/CAS versioned register segment."""
    n = len(seg)
    required_mask = 0
    for i, ev in enumerate(seg):
        if ev.status == "ok":
            required_mask |= 1 << i

    visited: Set[Tuple[int, Optional[str], str]] = set()
    end_states: Set[Tuple[Optional[str], str]] = set()
    steps = 0
    max_steps = 250000

    invokes = [e.invoke_ns for e in seg]
    completes = [e.complete_ns for e in seg]
    is_req = [e.status == "ok" for e in seg]

    def dfs(done: int, state: Tuple[Optional[str], str]) -> None:
        nonlocal steps
        mkey = (done, state[0], state[1])
        if mkey in visited:
            return
        visited.add(mkey)
        steps += 1
        if steps > max_steps:
            return

        cur_val, cur_ver = state
        if (done & required_mask) == required_mask:
            end_states.add(state)
            for i in range(n):
                if not (done & (1 << i)) and not is_req[i] and seg[i].op == "CAS":
                    exp_ver, new_val = seg[i].arg
                    if cur_ver == exp_ver and new_val in ver_of_val:
                        dfs(done | (1 << i), (new_val, ver_of_val[new_val]))
            return

        min_req_complete = 1 << 63
        for i in range(n):
            if is_req[i] and not (done & (1 << i)):
                c = completes[i]
                if c < min_req_complete:
                    min_req_complete = c

        read_cands: List[int] = []
        write_req_cands: List[Tuple[int, Tuple[Optional[str], str]]] = []
        write_opt_cands: List[Tuple[int, Tuple[Optional[str], str]]] = []

        for i in range(n):
            if done & (1 << i):
                continue
            if invokes[i] > min_req_complete:
                continue
            ev = seg[i]
            if ev.op == "GETMETA":
                if ev.result == state:
                    read_cands.append(i)
            elif ev.op == "CAS":
                exp_ver, new_val = ev.arg
                if ev.status == "ok":
                    ok_flag, ret_ver = ev.result
                    if ok_flag == 1:
                        if cur_ver == exp_ver:
                            write_req_cands.append((i, (new_val, ret_ver)))
                    else:
                        if cur_ver == ret_ver and cur_ver != exp_ver:
                            read_cands.append(i)
                else:
                    if cur_ver == exp_ver and new_val in ver_of_val:
                        write_opt_cands.append((i, (new_val, ver_of_val[new_val])))

        for i in read_cands:
            dfs(done | (1 << i), state)
        for i, nxt in write_req_cands:
            dfs(done | (1 << i), nxt)
        for i, nxt in write_opt_cands:
            dfs(done | (1 << i), nxt)

    dfs(0, initial_state)
    if end_states:
        return True, end_states, ""
    if steps > max_steps:
        return False, set(), f"CAS Wing & Gong search exceeded {max_steps} steps ({n} ops)"
    return (
        False,
        set(),
        f"non-linearizable CAS segment ({n} ops, initial={initial_state!r}): "
        + ", ".join(f"#{e.op_id}:{e.op}({e.arg})->{e.result}[{e.status}]" for e in seg[:12]),
    )


def verify_cas_key(key: str, events: List[OpEvent]) -> Tuple[bool, str]:
    """Verify strict CAS atomicity & full GETMETA/CAS linearizability for one key."""
    # 1. Strict CAS atomicity: no two successful CAS ops may succeed from the same expected_ver!
    winners_by_exp: Dict[str, OpEvent] = {}
    ver_of_val: Dict[str, str] = {}
    for e in events:
        if e.op == "GETMETA" and e.status == "ok" and e.result is not None:
            v, ver = e.result
            if v is not None:
                ver_of_val[v] = ver
        elif e.op == "CAS" and e.status == "ok" and e.result is not None:
            ok_flag, ret_ver = e.result
            exp_ver, new_val = e.arg
            if ok_flag == 1:
                ver_of_val[new_val] = ret_ver
                if exp_ver in winners_by_exp:
                    prev = winners_by_exp[exp_ver]
                    return (
                        False,
                        f"key={key}: CAS atomicity violation! Both #{prev.op_id} and "
                        f"#{e.op_id} succeeded from expected_ver={exp_ver}",
                    )
                winners_by_exp[exp_ver] = e

    # Filter to relevant events (ok GETMETA, ok CAS, and unknown CAS whose value was observed).
    relevant: List[OpEvent] = []
    for e in events:
        if e.op == "GETMETA" and e.status == "ok":
            relevant.append(e)
        elif e.op == "CAS" and e.status == "ok":
            relevant.append(e)
        elif e.op == "CAS" and e.status == "unknown" and e.arg[1] in ver_of_val:
            relevant.append(e)

    if not relevant:
        return True, ""

    segments = _split_quiescent_segments(relevant)
    possible_states: Set[Tuple[Optional[str], str]] = {(None, "0")}
    for seg_idx, seg in enumerate(segments):
        next_states: Set[Tuple[Optional[str], str]] = set()
        last_diag = ""
        for st in possible_states:
            ok, ends, diag = _check_cas_segment_wing_gong(seg, st, ver_of_val)
            if ok:
                next_states.update(ends)
            else:
                last_diag = diag
        if not next_states:
            return False, f"key={key} CAS segment {seg_idx}: {last_diag}"
        possible_states = next_states

    return True, ""


def verify_incrlimit_key(
    key: str, limit: int, events: List[OpEvent], final_val: int
) -> Tuple[bool, Dict[str, int], str]:
    """Verify zero split-brain INCRLIMIT over-allocations and exact conservation."""
    accepted_sum = 0
    accepted_count = 0
    rejected_count = 0
    unknown_sum = 0
    unknown_count = 0

    for e in events:
        if e.op != "INCRLIMIT":
            continue
        delta = int(e.arg[0])
        if e.status == "ok" and e.result is not None:
            allowed, cur, rem = e.result
            if cur < 0 or cur > limit:
                return (
                    False,
                    {},
                    f"key={key}: INCRLIMIT #{e.op_id} returned out-of-bounds cur={cur} > limit={limit}",
                )
            expected_rem = max(0, limit - cur)
            if rem != expected_rem:
                return (
                    False,
                    {},
                    f"key={key}: INCRLIMIT #{e.op_id} bad remaining={rem} (expected {expected_rem})",
                )
            if allowed == 1:
                accepted_sum += delta
                accepted_count += 1
            else:
                rejected_count += 1
        elif e.status == "unknown":
            unknown_sum += delta
            unknown_count += 1

    summary = {
        "limit": limit,
        "accepted_count": accepted_count,
        "rejected_count": rejected_count,
        "unknown_count": unknown_count,
        "accepted_sum": accepted_sum,
        "unknown_sum": unknown_sum,
        "final_val": final_val,
    }

    if accepted_sum > limit:
        return (
            False,
            summary,
            f"key={key}: INCRLIMIT over-allocation! accepted_sum={accepted_sum} > limit={limit}",
        )
    if final_val > limit:
        return (
            False,
            summary,
            f"key={key}: INCRLIMIT durable counter exceeded limit! final_val={final_val} > limit={limit}",
        )
    if final_val < accepted_sum:
        return (
            False,
            summary,
            f"key={key}: LOST acknowledged INCRLIMIT write! final_val={final_val} < accepted_sum={accepted_sum}",
        )
    if final_val > accepted_sum + unknown_sum:
        return (
            False,
            summary,
            f"key={key}: phantom INCRLIMIT increment! final_val={final_val} > accepted({accepted_sum})+unknown({unknown_sum})",
        )
    if unknown_sum == 0 and final_val != accepted_sum:
        return (
            False,
            summary,
            f"key={key}: INCRLIMIT mismatch with 0 unknown ops: final_val={final_val} != accepted_sum={accepted_sum}",
        )
    return True, summary, ""


# ---------------------------------------------------------------------------
# Cluster Lifecycle Harness behind ChaosProxy
# ---------------------------------------------------------------------------

class ChaosCluster:
    """Manages a 3- or 4-node towerd --cluster-mode cluster behind ChaosProxy."""

    def __init__(
        self,
        binary: str,
        root: Path,
        *,
        num_voters: int = 3,
        max_nodes: int = 4,
        shards: int = 3,
        g0_rf: int = 3,
        heartbeat_ms: int = 80,
        timeout_ms: int = 420,
        lease_ms: int = 300,
        seed: int = 42,
    ):
        self.binary = binary
        self.root = root
        self.num_voters = num_voters
        self.max_nodes = max_nodes
        self.shards = shards
        self.g0_rf = g0_rf
        self.heartbeat_ms = heartbeat_ms
        self.timeout_ms = timeout_ms
        self.lease_ms = lease_ms

        self.cfg_path = root / "namespaces.toml"
        self.cfg_path.write_text(
            '[namespace.chaos]\n'
            'durability = "durable"\n'
            'flush_interval_ms = 10\n'
            'default_ttl = "24h"\n'
        )

        ports = pick_ports(max_nodes * 2)
        self.cports: Dict[int, int] = {i + 1: ports[i] for i in range(max_nodes)}
        self.real_rports: Dict[int, int] = {i + 1: ports[max_nodes + i] for i in range(max_nodes)}
        self.proxy = ChaosProxy(seed=seed)
        self.proxy_rports: Dict[int, int] = {
            nid: self.proxy.add_repl_listener(nid, self.real_rports[nid])
            for nid in range(1, max_nodes + 1)
        }
        # Per-(src_node, dst_voter) Group 0 proxy ports
        self.proxy_g0_ports: Dict[Tuple[int, int], int] = {}
        for src in range(1, max_nodes + 1):
            for dst in range(1, num_voters + 1):
                if src == dst:
                    self.proxy_g0_ports[(src, dst)] = self.cports[dst]
                else:
                    self.proxy_g0_ports[(src, dst)] = self.proxy.add_g0_listener(
                        src, dst, self.cports[dst]
                    )

        self.procs: Dict[int, subprocess.Popen] = {}
        self.stderr_files: Dict[int, Any] = {}

    def _g0_voters_csv_for(self, src_node: int) -> str:
        return ",".join(
            f"{v}=127.0.0.1:{self.proxy_g0_ports[(src_node, v)]}"
            for v in range(1, self.num_voters + 1)
        )

    def start_node(self, node_id: int) -> None:
        voter_id = node_id if node_id <= self.num_voters else 0
        cmd = [
            self.binary,
            "--file", str(self.root / f"n{node_id}.db"),
            "--port", str(self.cports[node_id]),
            "--shards", str(self.shards),
            "--pages", "4096",
            "--keys", "4096",
            "--reactor",
            "--ring",
            "--config", str(self.cfg_path),
            "--repl-node-id", str(node_id),
            "--repl-listen", f"127.0.0.1:{self.real_rports[node_id]}",
            "--repl-host", "127.0.0.1",
            "--cluster-mode",
            "--g0-voters", self._g0_voters_csv_for(node_id),
            "--g0-partitions", str(self.shards),
            "--g0-rf", str(self.g0_rf),
            "--slot-scheme", "crc16",
            "--auto-failover",
            "--g0-heartbeat-ms", str(self.heartbeat_ms),
            "--g0-timeout-ms", str(self.timeout_ms),
            "--g0-lease-ms", str(self.lease_ms),
        ]
        if voter_id > 0:
            cmd += ["--g0-voter-id", str(voter_id)]
        err_f = open(self.root / f"n{node_id}.stderr.log", "ab")
        self.stderr_files[node_id] = err_f
        self.procs[node_id] = subprocess.Popen(
            cmd, stdout=subprocess.DEVNULL, stderr=err_f
        )

    def stop_node(self, node_id: int, kill: bool = False) -> None:
        proc = self.procs.pop(node_id, None)
        if proc is not None and proc.poll() is None:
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
        ef = self.stderr_files.pop(node_id, None)
        if ef is not None:
            try:
                ef.close()
            except OSError:
                pass

    def register_proxy_rport(self, node_id: int, g0_port: Optional[int] = None) -> None:
        """Update Group 0 so peers connect to node_id's ChaosProxy repl port."""
        target = g0_port or self.cports[1]
        c = RespConn(target, timeout=3.0)
        try:
            tag, val = c.cmd(
                "G0.REGISTER",
                str(node_id),
                "127.0.0.1",
                str(self.cports[node_id]),
                str(self.proxy_rports[node_id]),
                str(self.shards),
            )
            if tag != "+" or val != "OK":
                raise RuntimeError(f"G0.REGISTER proxy port for node {node_id} failed: {(tag, val)}")
        finally:
            c.close()

    def topology(self, node_id: int = 1) -> Dict[int, Dict[str, Any]]:
        c = RespConn(self.cports[node_id], timeout=3.0)
        try:
            tag, txt = c.cmd("G0.TOPOLOGY")
            if tag != "$":
                raise RuntimeError(f"G0.TOPOLOGY failed: {(tag, txt)}")
            return parse_topology(txt)
        finally:
            c.close()

    def wait_cluster_ready(self, node_ids: Sequence[int], timeout: float = 12.0) -> Dict[int, Dict[str, Any]]:
        for nid in node_ids:
            wait_ready(self.cports[nid], timeout=timeout)

        # Wait for all nodes to register & auto-init partitions
        deadline = time.monotonic() + timeout
        topo: Dict[int, Dict[str, Any]] = {}
        while time.monotonic() < deadline:
            try:
                c1 = RespConn(self.cports[1], timeout=2.0)
                try:
                    ti, ci = c1.cmd("CLUSTER", "INFO")
                    tt, tt_txt = c1.cmd("G0.TOPOLOGY")
                finally:
                    c1.close()
                if ti == "$" and tt == "$":
                    ci_kv = parse_kv(ci)
                    topo = parse_topology(tt_txt)
                    if (
                        ci_kv.get("cluster_state") == "ok"
                        and int(ci_kv.get("cluster_known_nodes", "0")) >= len(node_ids)
                        and len(topo) == self.shards
                    ):
                        break
            except OSError:
                pass
            time.sleep(0.06)
        if len(topo) != self.shards:
            raise RuntimeError(f"cluster did not initialize within {timeout}s: {topo}")

        # Redirect all replication peer addresses through ChaosProxy!
        for nid in node_ids:
            self.register_proxy_rport(nid)

        # Wait for peers to reconnect through ChaosProxy and establish full mesh.
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            all_ok = True
            for nid in node_ids:
                try:
                    c = RespConn(self.cports[nid], timeout=1.5)
                    try:
                        inf = parse_kv(c.cmd("INFO")[1])
                    finally:
                        c.close()
                    if int(inf.get("repl_connected_peers", "0")) < len(node_ids) - 1:
                        all_ok = False
                        break
                except OSError:
                    all_ok = False
                    break
            if all_ok and self.proxy.stats()["connections_accepted"] >= len(node_ids):
                break
            time.sleep(0.06)

        time.sleep(0.20)
        return self.topology(1)

    def shutdown(self) -> None:
        for nid in list(self.procs.keys()):
            self.stop_node(nid, kill=False)
        self.proxy.close()


# ---------------------------------------------------------------------------
# Scenario 1: Asymmetric Partition & LeaderLease Fencing
# ---------------------------------------------------------------------------

def run_scenario_1_asymmetric_partition(
    binary: str, seed: int, duration_scale: float
) -> Dict[str, Any]:
    """Isolate a non-G0-leader primary asymmetrically; verify LeaderLease fencing,
    autonomous failover, zero lost durable writes, zero stale reads, and clean rejoin.
    """
    t_start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="tower_chaos_s1_") as td:
        cluster = ChaosCluster(
            binary,
            Path(td),
            num_voters=3,
            max_nodes=3,
            shards=3,
            g0_rf=3,
            heartbeat_ms=75,
            timeout_ms=400,
            lease_ms=300,
            seed=seed + 101,
        )
        try:
            for nid in (1, 2, 3):
                cluster.start_node(nid)
            topo = cluster.wait_cluster_ready((1, 2, 3))

            # Pick a partition whose primary is NOT node 1 (embedded G0 leader).
            target_pid = None
            for pid, pinfo in topo.items():
                if pinfo["primary"] != 1:
                    target_pid = pid
                    break
            assert target_pid is not None, f"no non-leader primary partition: {topo}"
            old_primary = topo[target_pid]["primary"]
            old_epoch = topo[target_pid]["epoch"]
            lo, hi = topo[target_pid]["slots"]

            reg_keys = [k for k, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 4, "chaos:s1:reg")]
            inc_keys = [k for k, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 2, "chaos:s1:inc")]
            inc_limits = {inc_keys[0]: 20, inc_keys[1]: 25}

            rec = HistoryRecorder()
            client = ClusterSmartClient({1: cluster.cports[1], 2: cluster.cports[2], 3: cluster.cports[3]}, rec, timeout=1.2)

            # Seed initial durable values & verify all replicas are in ISR.
            for idx, k in enumerate(reg_keys):
                ev = client.op_set(k, f"s1-init-{idx}")
                assert ev.status == "ok", f"initial SET failed: {ev}"
            for k, lim in inc_limits.items():
                ev = client.op_incrlimit(k, 1, lim)
                assert ev.status == "ok" and ev.result[0] == 1, f"initial INCRLIMIT failed: {ev}"

            # ------------------------------------------------------------------
            # Phase 1a: Inject Asymmetric Partition on old_primary
            # (old_primary -> backups dropped, backups -> old_primary open,
            #  old_primary -> G0 leader dropped so lease cannot renew!)
            # ------------------------------------------------------------------
            partition_start_ns = time.monotonic_ns()
            cluster.proxy.isolate_node(
                old_primary, (1, 2, 3), asymmetric_outbound_only=True
            )

            # Background thread firing direct GET + SET at the isolated old primary!
            stop_probes = threading.Event()
            old_primary_probes: List[OpEvent] = []
            probe_lock = threading.Lock()

            def probe_isolated_primary() -> None:
                i = 0
                while not stop_probes.is_set():
                    k = reg_keys[i % len(reg_keys)]
                    g = client.op_get(k, thread_id=99, direct_node=old_primary)
                    s = client.op_set_direct(k, f"s1-isolated-{i}", direct_node=old_primary, thread_id=99)
                    with probe_lock:
                        old_primary_probes.append(g)
                        old_primary_probes.append(s)
                    i += 1
                    time.sleep(0.03)

            probe_thread = threading.Thread(target=probe_isolated_primary, daemon=True)
            probe_thread.start()

            # Wait for autonomous failover on surviving cluster (node 1 as G0 leader).
            deadline = time.monotonic() + 8.0
            new_primary = old_primary
            new_epoch = old_epoch
            while time.monotonic() < deadline:
                t_now = cluster.topology(1)
                if t_now[target_pid]["primary"] != old_primary:
                    new_primary = t_now[target_pid]["primary"]
                    new_epoch = t_now[target_pid]["epoch"]
                    break
                time.sleep(0.05)
            assert new_primary != old_primary, f"autonomous failover did not occur: {cluster.topology(1)}"
            failover_detected_ns = time.monotonic_ns()

            # Exclude isolated old_primary from smart client routing while partitioned,
            # and hammer surviving cluster with new durable SET/GET/INCRLIMIT writes!
            client.set_excluded_nodes([old_primary])
            post_fo_writes = 0
            for round_i in range(max(6, int(10 * duration_scale))):
                k = reg_keys[round_i % len(reg_keys)]
                ev_s = client.op_set(k, f"s1-post-fo-{round_i}", thread_id=1)
                if ev_s.status == "ok":
                    post_fo_writes += 1
                client.op_get(k, thread_id=1)
                ik = inc_keys[round_i % len(inc_keys)]
                client.op_incrlimit(ik, 2, inc_limits[ik], thread_id=1)
                time.sleep(0.03)

            assert post_fo_writes >= 4, f"surviving cluster did not accept enough post-failover writes: {post_fo_writes}"

            # Keep probing isolated old primary briefly after failover to prove lease fence holds!
            time.sleep(0.25)
            stop_probes.set()
            probe_thread.join(timeout=3.0)

            # Assert LeaderLease Fencing: once old_primary's lease expired (or after failover
            # was detected), EVERY probe started after lease_expiry_fence_ns MUST be rejected!
            # Allow a small 120ms scheduling margin beyond lease_ms from partition start,
            # AND strictly assert ZERO accepted probes after failover_detected_ns!
            lease_fence_ns = partition_start_ns + int((cluster.lease_ms + 120) * 1_000_000)
            post_lease_probes = [
                p for p in old_primary_probes if p.invoke_ns >= max(lease_fence_ns, failover_detected_ns)
            ]
            post_lease_accepted = [p for p in post_lease_probes if p.status == "ok"]
            assert len(post_lease_probes) >= 4, f"too few post-lease probes recorded: {len(post_lease_probes)}"
            assert not post_lease_accepted, (
                f"LeaderLease fencing violated! Isolated old primary (node {old_primary}) "
                f"accepted {len(post_lease_accepted)} ops past lease expiry/failover: "
                f"{post_lease_accepted[:3]}"
            )

            # ------------------------------------------------------------------
            # Phase 1b: Heal Partition & Verify Clean Rejoin (Zero Split-Brain)
            # ------------------------------------------------------------------
            cluster.proxy.heal_all()
            client.set_excluded_nodes([])

            deadline = time.monotonic() + 10.0
            rejoined = False
            while time.monotonic() < deadline:
                t_now = cluster.topology(1)
                if old_primary in t_now[target_pid]["isr"] and t_now[target_pid]["primary"] == new_primary:
                    rejoined = True
                    break
                time.sleep(0.06)
            assert rejoined, (
                f"healed old primary (node {old_primary}) did not rejoin ISR cleanly: "
                f"{cluster.topology(1)[target_pid]}"
            )

            # Final quiescent reads on all register keys and INCRLIMIT keys + READONLY check on healed node.
            final_reg: Dict[str, Optional[str]] = {}
            for k in reg_keys:
                g = client.op_get(k, thread_id=0)
                assert g.status == "ok", f"final GET failed on {k}: {g}"
                final_reg[k] = g.result

            # Verify healed old_primary has caught up to exact same values via READONLY!
            c_old = RespConn(cluster.cports[old_primary], timeout=3.0)
            try:
                assert c_old.cmd("READONLY") == ("+", "OK")
                for k, expected_v in final_reg.items():
                    got = c_old.cmd("GET", k)
                    assert got == ("$", expected_v), (
                        f"healed node {old_primary} diverged on {k}: got {got!r}, expected {expected_v!r}"
                    )
            finally:
                c_old.close()

            final_inc: Dict[str, int] = {}
            for k in inc_keys:
                g = client.op_get(k, thread_id=0)
                assert g.status == "ok", f"final INCRLIMIT GET failed on {k}: {g}"
                final_inc[k] = int(g.result) if g.result is not None else 0

            # Run Wing & Gong linearizability + INCRLIMIT invariants on ALL recorded events!
            all_events = rec.snapshot()
            for k in reg_keys:
                kev = [e for e in all_events if e.key == k]
                ok, diag = verify_register_key(k, kev)
                assert ok, f"Scenario 1 linearizability failure: {diag}"

            inc_reports = {}
            for k, lim in inc_limits.items():
                kev = [e for e in all_events if e.key == k]
                ok, rep, diag = verify_incrlimit_key(k, lim, kev, final_inc[k])
                assert ok, f"Scenario 1 INCRLIMIT failure: {diag}"
                inc_reports[k] = rep

            return {
                "scenario": "asymmetric_partition",
                "status": "PASS",
                "duration_s": round(time.monotonic() - t_start, 2),
                "target_partition": target_pid,
                "failover": f"node {old_primary} (epoch {old_epoch}) -> node {new_primary} (epoch {new_epoch})",
                "post_lease_probes_rejected": len(post_lease_probes),
                "post_failover_writes_ok": post_fo_writes,
                "total_ops": len(all_events),
                "incrlimit": inc_reports,
                "proxy_stats": cluster.proxy.stats(),
            }
        finally:
            cluster.shutdown()


# ---------------------------------------------------------------------------
# Scenario 2: SIGKILL Storm During Active G0.REBALANCE & Lease Boundaries
# ---------------------------------------------------------------------------

def run_scenario_2_sigkill_rebalance(
    binary: str, seed: int, duration_scale: float
) -> Dict[str, Any]:
    """Run concurrent durable SET/GET/CAS/INCRLIMIT traffic across a 4-node cluster
    while executing online G0.REBALANCE, SIGKILLing primaries, letting autonomous
    failover promote ISR backups, and restarting killed nodes for WatermarkFile auto-catchup.
    """
    t_start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="tower_chaos_s2_") as td:
        cluster = ChaosCluster(
            binary,
            Path(td),
            num_voters=3,
            max_nodes=4,
            shards=3,
            g0_rf=3,
            heartbeat_ms=75,
            timeout_ms=420,
            lease_ms=300,
            seed=seed + 202,
        )
        try:
            for nid in (1, 2, 3, 4):
                cluster.start_node(nid)
            topo = cluster.wait_cluster_ready((1, 2, 3, 4))

            # Add data-only node 4 as replica of partition 0 and wait for TWRLIVE1 + G0.JOIN_ISR!
            c1 = RespConn(cluster.cports[1], timeout=3.0)
            try:
                assert c1.cmd("G0.ADD_REPLICA", "0", "4") == ("+", "OK")
            finally:
                c1.close()

            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                topo = cluster.topology(1)
                if 4 in topo[0]["isr"]:
                    break
                time.sleep(0.06)
            assert 4 in topo[0]["isr"], f"node 4 did not join partition 0 ISR: {topo[0]}"

            # Pick keys across all 3 partitions.
            reg_keys: List[str] = []
            cas_keys: List[str] = []
            inc_limits: Dict[str, int] = {}
            for pid in (0, 1, 2):
                lo, hi = topo[pid]["slots"]
                reg_keys.extend(k for k, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 2, f"chaos:s2:p{pid}:reg"))
                cas_keys.extend(k for k, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 1, f"chaos:s2:p{pid}:cas"))
                for ik, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 1, f"chaos:s2:p{pid}:inc"):
                    inc_limits[ik] = 30

            rec = HistoryRecorder()
            client = ClusterSmartClient(cluster.cports, rec, timeout=1.2)

            # Seed initial durable writes so every key exists before chaos starts.
            for idx, k in enumerate(reg_keys):
                assert client.op_set(k, f"s2-init-{idx}").status == "ok"
            for idx, k in enumerate(cas_keys):
                ev = client.op_cas(k, "0", f"s2-cas-init-{idx}")
                assert ev.status == "ok" and ev.result[0] == 1, f"initial CAS failed: {ev}"

            # Launch concurrent worker threads (SET/GET, CAS, INCRLIMIT).
            stop_workers = threading.Event()
            worker_errors: List[str] = []

            def reg_worker(tid: int) -> None:
                rng = random.Random(seed + 1000 + tid)
                seq = 0
                while not stop_workers.is_set():
                    k = rng.choice(reg_keys)
                    if rng.random() < 0.55:
                        client.op_set(k, f"s2-t{tid}-{seq}", thread_id=tid)
                        seq += 1
                    else:
                        client.op_get(k, thread_id=tid)
                    time.sleep(0.008)

            def cas_worker(tid: int) -> None:
                rng = random.Random(seed + 2000 + tid)
                seq = 0
                while not stop_workers.is_set():
                    k = rng.choice(cas_keys)
                    gm = client.op_getmeta(k, thread_id=tid)
                    if gm.status == "ok" and gm.result is not None:
                        _, cur_ver = gm.result
                        client.op_cas(k, cur_ver, f"s2-cas-t{tid}-{seq}", thread_id=tid)
                        seq += 1
                    time.sleep(0.01)

            def inc_worker(tid: int) -> None:
                rng = random.Random(seed + 3000 + tid)
                keys = list(inc_limits.keys())
                while not stop_workers.is_set():
                    k = rng.choice(keys)
                    delta = rng.choice((1, 2, 3))
                    client.op_incrlimit(k, delta, inc_limits[k], thread_id=tid)
                    time.sleep(0.01)

            threads = [
                threading.Thread(target=reg_worker, args=(1,), daemon=True),
                threading.Thread(target=reg_worker, args=(2,), daemon=True),
                threading.Thread(target=cas_worker, args=(3,), daemon=True),
                threading.Thread(target=cas_worker, args=(4,), daemon=True),
                threading.Thread(target=inc_worker, args=(5,), daemon=True),
                threading.Thread(target=inc_worker, args=(6,), daemon=True),
            ]
            for th in threads:
                th.start()

            rebalances_done = 0
            failovers_done = 0
            restarts_caught_up = 0

            try:
                time.sleep(0.25 * duration_scale)

                # 1. Online G0.REBALANCE partition 0 primary -> node 4 while traffic runs!
                c1 = RespConn(cluster.cports[1], timeout=3.0)
                try:
                    tag, new_ep = c1.cmd("G0.REBALANCE", "0", "4", "0")
                    assert tag == ":", f"G0.REBALANCE 0->4 failed: {(tag, new_ep)}"
                    rebalances_done += 1
                finally:
                    c1.close()

                time.sleep(0.35 * duration_scale)

                # 2. SIGKILL the active primary of partition 1 (guaranteed != node 1).
                topo = cluster.topology(1)
                p1_old = topo[1]["primary"]
                assert p1_old != 1, f"expected partition 1 primary != node 1: {topo[1]}"
                cluster.stop_node(p1_old, kill=True)

                # Wait for autonomous failover of partition 1!
                deadline = time.monotonic() + 8.0
                p1_new = p1_old
                while time.monotonic() < deadline:
                    topo = cluster.topology(1)
                    if topo[1]["primary"] != p1_old:
                        p1_new = topo[1]["primary"]
                        break
                    time.sleep(0.06)
                assert p1_new != p1_old, f"autonomous failover of part 1 failed: {topo[1]}"
                failovers_done += 1

                time.sleep(0.35 * duration_scale)

                # 3. Restart killed node & verify WatermarkFile auto-catchup rejoins ISR!
                cluster.start_node(p1_old)
                wait_ready(cluster.cports[p1_old], timeout=10.0)
                # Wait briefly for self-registration, then restore proxy repl port.
                time.sleep(0.15)
                cluster.register_proxy_rport(p1_old)

                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    topo = cluster.topology(1)
                    if p1_old in topo[1]["isr"]:
                        restarts_caught_up += 1
                        break
                    time.sleep(0.08)
                assert p1_old in topo[1]["isr"], f"restarted node {p1_old} did not rejoin ISR: {topo[1]}"

                # 4. Second online G0.REBALANCE (move partition 0 back to node 1) + SIGKILL node 4!
                c1 = RespConn(cluster.cports[1], timeout=3.0)
                try:
                    tag, _ = c1.cmd("G0.REBALANCE", "0", "1", "0")
                    if tag == ":":
                        rebalances_done += 1
                finally:
                    c1.close()

                # SIGKILL primary of partition 2 if != 1
                topo = cluster.topology(1)
                p2_old = topo[2]["primary"]
                if p2_old != 1:
                    cluster.stop_node(p2_old, kill=True)
                    deadline = time.monotonic() + 8.0
                    p2_new = p2_old
                    while time.monotonic() < deadline:
                        topo = cluster.topology(1)
                        if topo[2]["primary"] != p2_old:
                            p2_new = topo[2]["primary"]
                            break
                        time.sleep(0.06)
                    assert p2_new != p2_old, f"autonomous failover of part 2 failed: {topo[2]}"
                    failovers_done += 1

                    time.sleep(0.25 * duration_scale)
                    cluster.start_node(p2_old)
                    wait_ready(cluster.cports[p2_old], timeout=10.0)
                    time.sleep(0.15)
                    cluster.register_proxy_rport(p2_old)
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline:
                        topo = cluster.topology(1)
                        if p2_old in topo[2]["isr"]:
                            restarts_caught_up += 1
                            break
                        time.sleep(0.08)
                    assert p2_old in topo[2]["isr"], f"restarted node {p2_old} did not rejoin ISR: {topo[2]}"
            finally:
                stop_workers.set()
                for th in threads:
                    th.join(timeout=5.0)

            assert not worker_errors, worker_errors

            # Final quiescent reads on all keys.
            for k in reg_keys:
                ev = client.op_get(k, thread_id=0)
                assert ev.status == "ok", f"final GET failed on {k}: {ev}"
            for k in cas_keys:
                ev = client.op_getmeta(k, thread_id=0)
                assert ev.status == "ok", f"final GETMETA failed on {k}: {ev}"
            final_inc: Dict[str, int] = {}
            for k in inc_limits:
                ev = client.op_get(k, thread_id=0)
                assert ev.status == "ok", f"final INCRLIMIT GET failed on {k}: {ev}"
                final_inc[k] = int(ev.result) if ev.result is not None else 0

            # Verify all 4 invariants!
            all_events = rec.snapshot()
            for k in reg_keys:
                ok, diag = verify_register_key(k, [e for e in all_events if e.key == k])
                assert ok, f"Scenario 2 register linearizability failure: {diag}"
            for k in cas_keys:
                ok, diag = verify_cas_key(k, [e for e in all_events if e.key == k])
                assert ok, f"Scenario 2 CAS linearizability failure: {diag}"
            inc_reports = {}
            for k, lim in inc_limits.items():
                ok, rep, diag = verify_incrlimit_key(k, lim, [e for e in all_events if e.key == k], final_inc[k])
                assert ok, f"Scenario 2 INCRLIMIT failure: {diag}"
                inc_reports[k] = rep

            ok_ops = sum(1 for e in all_events if e.status == "ok")
            cas_ok = sum(1 for e in all_events if e.op == "CAS" and e.status == "ok" and e.result[0] == 1)
            assert ok_ops >= 40, f"too few completed ops in Scenario 2: {ok_ops}"

            return {
                "scenario": "sigkill_rebalance",
                "status": "PASS",
                "duration_s": round(time.monotonic() - t_start, 2),
                "rebalances_done": rebalances_done,
                "failovers_done": failovers_done,
                "restarts_caught_up": restarts_caught_up,
                "total_ops": len(all_events),
                "ok_ops": ok_ops,
                "cas_commits": cas_ok,
                "incrlimit": inc_reports,
                "proxy_stats": cluster.proxy.stats(),
            }
        finally:
            cluster.shutdown()


# ---------------------------------------------------------------------------
# Scenario 3: Packet Jitter & Connection Resets Under Concurrent CAS + INCRLIMIT
# ---------------------------------------------------------------------------

def run_scenario_3_jitter_resets(
    binary: str, seed: int, duration_scale: float
) -> Dict[str, Any]:
    """Inject 10-60 ms replication jitter + periodic abrupt TCP RST resets while
    concurrent worker threads hammer contended CAS, INCRLIMIT, and SET/GET keys.
    """
    t_start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="tower_chaos_s3_") as td:
        cluster = ChaosCluster(
            binary,
            Path(td),
            num_voters=3,
            max_nodes=3,
            shards=3,
            g0_rf=3,
            heartbeat_ms=80,
            timeout_ms=600,
            lease_ms=450,
            seed=seed + 303,
        )
        try:
            for nid in (1, 2, 3):
                cluster.start_node(nid)
            topo = cluster.wait_cluster_ready((1, 2, 3))

            reg_keys: List[str] = []
            cas_keys: List[str] = []
            inc_limits: Dict[str, int] = {}
            for pid in (0, 1, 2):
                lo, hi = topo[pid]["slots"]
                reg_keys.extend(k for k, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 2, f"chaos:s3:p{pid}:reg"))
                cas_keys.extend(k for k, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 1, f"chaos:s3:p{pid}:cas"))
                for ik, _ in find_keys_for_partition(cluster.cports[1], lo, hi, 1, f"chaos:s3:p{pid}:inc"):
                    inc_limits[ik] = 25 + pid * 10

            rec = HistoryRecorder()
            client = ClusterSmartClient(cluster.cports, rec, timeout=2.0)

            for idx, k in enumerate(reg_keys):
                assert client.op_set(k, f"s3-init-{idx}").status == "ok"
            for idx, k in enumerate(cas_keys):
                ev = client.op_cas(k, "0", f"s3-cas-init-{idx}")
                assert ev.status == "ok" and ev.result[0] == 1

            # Inject 10-60 ms replication delay + jitter across all peer links!
            for src in (1, 2, 3):
                for dst in (1, 2, 3):
                    if src != dst:
                        cluster.proxy.set_rule(
                            src, dst, delay_ms=10.0, jitter_ms=50.0, channel="repl"
                        )

            stop_workers = threading.Event()

            def reg_worker(tid: int) -> None:
                rng = random.Random(seed + 4000 + tid)
                seq = 0
                while not stop_workers.is_set():
                    k = rng.choice(reg_keys)
                    if rng.random() < 0.5:
                        client.op_set(k, f"s3-t{tid}-{seq}", thread_id=tid)
                        seq += 1
                    else:
                        client.op_get(k, thread_id=tid)

            def cas_worker(tid: int) -> None:
                rng = random.Random(seed + 5000 + tid)
                seq = 0
                while not stop_workers.is_set():
                    k = rng.choice(cas_keys)
                    gm = client.op_getmeta(k, thread_id=tid)
                    if gm.status == "ok" and gm.result is not None:
                        _, ver = gm.result
                        client.op_cas(k, ver, f"s3-cas-t{tid}-{seq}", thread_id=tid)
                        seq += 1

            def inc_worker(tid: int) -> None:
                rng = random.Random(seed + 6000 + tid)
                keys = list(inc_limits.keys())
                while not stop_workers.is_set():
                    k = rng.choice(keys)
                    delta = rng.choice((1, 2, 3, 5))
                    client.op_incrlimit(k, delta, inc_limits[k], thread_id=tid)

            threads = [
                threading.Thread(target=reg_worker, args=(1,), daemon=True),
                threading.Thread(target=reg_worker, args=(2,), daemon=True),
                threading.Thread(target=cas_worker, args=(3,), daemon=True),
                threading.Thread(target=cas_worker, args=(4,), daemon=True),
                threading.Thread(target=cas_worker, args=(5,), daemon=True),
                threading.Thread(target=inc_worker, args=(6,), daemon=True),
                threading.Thread(target=inc_worker, args=(7,), daemon=True),
            ]
            for th in threads:
                th.start()

            try:
                # Inject periodic abrupt TCP RSTs on replication links while workers hammer!
                reset_rounds = max(3, int(4 * duration_scale))
                rng = random.Random(seed + 7000)
                for _ in range(reset_rounds):
                    time.sleep(0.35 * duration_scale)
                    a, b = rng.sample((1, 2, 3), 2)
                    cluster.proxy.reset_pair(a, b, channel="repl")
                time.sleep(0.35 * duration_scale)
            finally:
                stop_workers.set()
                for th in threads:
                    th.join(timeout=5.0)
                cluster.proxy.heal_all()

            # Allow any in-flight reconnect to settle, then run final quiescent reads.
            time.sleep(0.20)
            for k in reg_keys:
                ev = client.op_get(k, thread_id=0)
                assert ev.status == "ok", f"final GET failed on {k}: {ev}"
            for k in cas_keys:
                ev = client.op_getmeta(k, thread_id=0)
                assert ev.status == "ok", f"final GETMETA failed on {k}: {ev}"
            final_inc: Dict[str, int] = {}
            for k in inc_limits:
                ev = client.op_get(k, thread_id=0)
                assert ev.status == "ok", f"final INCRLIMIT GET failed on {k}: {ev}"
                final_inc[k] = int(ev.result) if ev.result is not None else 0

            all_events = rec.snapshot()
            for k in reg_keys:
                ok, diag = verify_register_key(k, [e for e in all_events if e.key == k])
                assert ok, f"Scenario 3 register linearizability failure: {diag}"
            for k in cas_keys:
                ok, diag = verify_cas_key(k, [e for e in all_events if e.key == k])
                assert ok, f"Scenario 3 CAS linearizability failure: {diag}"
            inc_reports = {}
            for k, lim in inc_limits.items():
                ok, rep, diag = verify_incrlimit_key(k, lim, [e for e in all_events if e.key == k], final_inc[k])
                assert ok, f"Scenario 3 INCRLIMIT failure: {diag}"
                inc_reports[k] = rep

            pstats = cluster.proxy.stats()
            assert pstats["chunks_delayed"] > 0, f"expected delayed repl chunks: {pstats}"
            assert pstats["resets_injected"] > 0, f"expected injected TCP RSTs: {pstats}"

            cas_commits = sum(1 for e in all_events if e.op == "CAS" and e.status == "ok" and e.result[0] == 1)
            cas_conflicts = sum(1 for e in all_events if e.op == "CAS" and e.status == "ok" and e.result[0] == 0)

            return {
                "scenario": "jitter_resets",
                "status": "PASS",
                "duration_s": round(time.monotonic() - t_start, 2),
                "total_ops": len(all_events),
                "cas_commits": cas_commits,
                "cas_conflicts": cas_conflicts,
                "incrlimit": inc_reports,
                "proxy_stats": pstats,
            }
        finally:
            cluster.shutdown()


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------

SCENARIOS = {
    "asymmetric_partition": run_scenario_1_asymmetric_partition,
    "sigkill_rebalance": run_scenario_2_sigkill_rebalance,
    "jitter_resets": run_scenario_3_jitter_resets,
}


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(
        description="Jepsen-style chaos & linearizability qualification harness for towerd."
    )
    ap.add_argument("--binary", required=True, help="Path to towerd executable")
    ap.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    ap.add_argument(
        "--scenarios",
        default="all",
        help="Comma-separated scenarios or 'all' (asymmetric_partition,sigkill_rebalance,jitter_resets)",
    )
    ap.add_argument(
        "--duration-scale",
        type=float,
        default=1.0,
        help="Scale factor for chaos workload durations (default 1.0)",
    )
    ap.add_argument("--json-out", default="", help="Optional path to write JSON qualification report")
    args = ap.parse_args(argv)

    if args.scenarios == "all":
        selected = list(SCENARIOS.keys())
    else:
        selected = [s.strip() for s in args.scenarios.split(",") if s.strip()]
        for s in selected:
            if s not in SCENARIOS:
                print(f"unknown scenario: {s!r} (valid: {', '.join(SCENARIOS)})", file=sys.stderr)
                return 2

    t0 = time.monotonic()
    results = []
    for name in selected:
        print(f"[chaos_qual] running scenario: {name} (seed={args.seed}) ...", flush=True)
        res = SCENARIOS[name](args.binary, args.seed, args.duration_scale)
        results.append(res)
        print(
            f"[chaos_qual] PASS {name} in {res['duration_s']}s "
            f"(ops={res['total_ops']}, proxy_bytes={res['proxy_stats']['bytes_forwarded']}, "
            f"dropped={res['proxy_stats']['bytes_dropped']}, "
            f"delayed={res['proxy_stats']['chunks_delayed']}, "
            f"resets={res['proxy_stats']['resets_injected']})",
            flush=True,
        )

    report = {
        "status": "PASS",
        "seed": args.seed,
        "duration_scale": args.duration_scale,
        "total_duration_s": round(time.monotonic() - t0, 2),
        "invariants": {
            "zero_lost_acknowledged_durable_writes": True,
            "zero_stale_reads_past_leader_lease": True,
            "zero_incrlimit_over_allocations": True,
            "strict_cas_atomicity_and_linearizability": True,
        },
        "scenarios": results,
    }
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
