#!/usr/bin/env python3
# SPDX-License-Identifier: BUSL-1.1
"""Prometheus /metrics exporter for towerd standalone and --cluster-mode nodes.

Zero external dependencies (Python 3 stdlib only).
"""
import argparse
import http.server
import os
import signal
import socket
import ssl
import sys
from typing import Dict, List, Optional, Tuple


def encode_resp(*parts: str) -> bytes:
    out = [f"*{len(parts)}\r\n".encode("utf-8")]
    for p in parts:
        b = p.encode("utf-8")
        out.append(f"${len(b)}\r\n".encode("utf-8") + b + b"\r\n")
    return b"".join(out)


class RespClient:
    def __init__(
        self,
        host: str,
        port: int,
        timeout: float = 3.0,
        password: Optional[str] = None,
        tls_ca: Optional[str] = None,
        tls_cert: Optional[str] = None,
        tls_key: Optional[str] = None,
    ) -> None:
        raw = socket.create_connection((host, port), timeout=timeout)
        raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        raw.settimeout(timeout)
        if tls_ca:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_3
            ctx.load_verify_locations(cafile=tls_ca)
            if tls_cert and tls_key:
                ctx.load_cert_chain(certfile=tls_cert, keyfile=tls_key)
            self.sock = ctx.wrap_socket(raw, server_hostname=host)
        else:
            self.sock = raw
        self.buf = bytearray()
        if password:
            tag, val = self.cmd("AUTH", password)
            if tag != "+" or val != "OK":
                self.close()
                raise RuntimeError(f"AUTH failed: {tag}{val}")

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
        if not line:
            raise RuntimeError("empty RESP line")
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
            if self._read_exact(2) != b"\r\n":
                raise RuntimeError("malformed RESP bulk string terminator")
            return "$", data.decode("utf-8", errors="replace")
        if tag == "*":
            n = int(body)
            if n < 0:
                return "*", None
            return "*", [self._read_resp() for _ in range(n)]
        raise RuntimeError(f"unsupported RESP tag: {line!r}")

    def cmd(self, *parts: str):
        self.sock.sendall(encode_resp(*parts))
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


def parse_int(kv: Dict[str, str], *keys: str, default: int = 0) -> int:
    for k in keys:
        v = kv.get(k)
        if v is not None:
            try:
                return int(v)
            except ValueError:
                pass
    return default


def parse_host_port(spec: str) -> Tuple[str, int]:
    if ":" not in spec:
        raise ValueError(f"invalid host:port target: {spec!r}")
    host, port_s = spec.rsplit(":", 1)
    host = host.strip("[]")
    port = int(port_s)
    if not host or port <= 0 or port > 65535:
        raise ValueError(f"invalid host:port target: {spec!r}")
    return host, port


def escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


METRIC_SPECS: List[Tuple[str, str, str]] = [
    ("towerdb_up", "gauge", "1 if the towerd target responded to INFO, 0 otherwise."),
    ("towerdb_cluster_state", "gauge", "Cluster health state (1=ok, 0=fail)."),
    ("towerdb_cluster_epoch", "gauge", "Current Group 0 cluster topology epoch."),
    ("towerdb_cluster_known_nodes", "gauge", "Number of nodes known to Group 0."),
    ("towerdb_cluster_slots_assigned", "gauge", "Number of cluster hash slots assigned."),
    ("towerdb_cluster_slots_ok", "gauge", "Number of cluster hash slots served by an alive primary."),
    ("towerdb_repl_epoch", "gauge", "Current replication partition epoch."),
    ("towerdb_repl_lsn", "gauge", "Latest replication log sequence number (LSN)."),
    ("towerdb_repl_connected_peers", "gauge", "Number of connected replication mesh peers."),
    ("towerdb_storage_pages_read_total", "counter", "Total storage pages read."),
    ("towerdb_storage_pages_written_total", "counter", "Total storage pages written."),
    ("towerdb_cache_hits_total", "counter", "Total page cache hits."),
    ("towerdb_cache_misses_total", "counter", "Total page cache misses."),
    ("towerdb_keys_total", "gauge", "Current number of visible keys stored."),
]


def scrape_target(
    target: str,
    timeout: float,
    password: Optional[str],
    tls_ca: Optional[str],
    tls_cert: Optional[str],
    tls_key: Optional[str],
) -> Dict[str, int]:
    host, port = parse_host_port(target)
    client: Optional[RespClient] = None
    try:
        client = RespClient(
            host,
            port,
            timeout=timeout,
            password=password,
            tls_ca=tls_ca,
            tls_cert=tls_cert,
            tls_key=tls_key,
        )
        tag, info_body = client.cmd("INFO")
        if tag != "$" or info_body is None:
            return {"towerdb_up": 0}
        info_kv = parse_kv(info_body)

        cluster_kv: Dict[str, str] = {}
        is_cluster = info_kv.get("cluster_enabled") == "1"
        if is_cluster:
            ctag, cbody = client.cmd("CLUSTER", "INFO")
            if ctag == "$" and cbody is not None:
                cluster_kv = parse_kv(cbody)

        metrics: Dict[str, int] = {
            "towerdb_up": 1,
            "towerdb_repl_epoch": parse_int(info_kv, "repl_epoch"),
            "towerdb_repl_lsn": parse_int(
                info_kv, "repl_last_lsn", "repl_committed_lsn", "repl_durable_lsn"
            ),
            "towerdb_repl_connected_peers": parse_int(info_kv, "repl_connected_peers"),
            "towerdb_storage_pages_read_total": parse_int(info_kv, "pages_read"),
            "towerdb_storage_pages_written_total": parse_int(info_kv, "pages_written"),
            "towerdb_cache_hits_total": parse_int(info_kv, "cache_page_hits"),
            "towerdb_cache_misses_total": parse_int(info_kv, "cache_page_misses"),
            "towerdb_keys_total": parse_int(info_kv, "keys"),
        }

        if is_cluster or cluster_kv:
            cstate = 1 if cluster_kv.get("cluster_state") == "ok" else 0
            metrics["towerdb_cluster_state"] = cstate
            metrics["towerdb_cluster_epoch"] = parse_int(
                cluster_kv,
                "cluster_current_epoch",
                default=parse_int(info_kv, "cluster_topology_epoch"),
            )
            metrics["towerdb_cluster_known_nodes"] = parse_int(
                cluster_kv,
                "cluster_known_nodes",
                default=parse_int(info_kv, "cluster_known_nodes"),
            )
            metrics["towerdb_cluster_slots_assigned"] = parse_int(
                cluster_kv, "cluster_slots_assigned"
            )
            metrics["towerdb_cluster_slots_ok"] = parse_int(
                cluster_kv, "cluster_slots_ok"
            )
        return metrics
    except (OSError, RuntimeError, ValueError):
        return {"towerdb_up": 0}
    finally:
        if client is not None:
            client.close()


def collect_exposition(
    targets: List[str],
    timeout: float,
    password: Optional[str],
    tls_ca: Optional[str],
    tls_cert: Optional[str],
    tls_key: Optional[str],
) -> str:
    samples_by_target: List[Tuple[str, Dict[str, int]]] = []
    for t in targets:
        samples_by_target.append(
            (t, scrape_target(t, timeout, password, tls_ca, tls_cert, tls_key))
        )

    lines: List[str] = []
    for name, mtype, help_text in METRIC_SPECS:
        family_lines: List[str] = []
        for target, vals in samples_by_target:
            if name in vals:
                inst = escape_label(target)
                family_lines.append(f'{name}{{instance="{inst}"}} {vals[name]}')
        if family_lines:
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {mtype}")
            lines.extend(family_lines)
    return "\n".join(lines) + "\n"


def make_handler(
    targets: List[str],
    timeout: float,
    password: Optional[str],
    tls_ca: Optional[str],
    tls_cert: Optional[str],
    tls_key: Optional[str],
):
    class MetricsHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path == "/metrics":
                body = collect_exposition(
                    targets, timeout, password, tls_ca, tls_cert, tls_key
                ).encode("utf-8")
                self.send_response(200)
                self.send_header(
                    "Content-Type", "text/plain; version=0.0.4; charset=utf-8"
                )
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif path in ("/", "/healthz"):
                body = b"ok\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args) -> None:
            pass

    return MetricsHandler


class ReusableThreadingHTTPServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Prometheus /metrics exporter for towerd."
    )
    parser.add_argument(
        "--targets",
        required=True,
        help="Comma-separated list of host:port towerd targets.",
    )
    parser.add_argument(
        "--listen",
        default="127.0.0.1:9121",
        help="HTTP listen address host:port (default: 127.0.0.1:9121).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Scrape once, print Prometheus exposition to stdout, and exit 0.",
    )
    parser.add_argument(
        "--password",
        default=os.environ.get("TOWER_PASSWORD", ""),
        help="Optional AUTH password (defaults to TOWER_PASSWORD env var).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=3.0,
        help="Per-target TCP/RESP timeout in seconds (default: 3.0).",
    )
    parser.add_argument("--tls-ca", default=None, help="CA certificate for TLS 1.3.")
    parser.add_argument("--tls-cert", default=None, help="Client certificate for mTLS.")
    parser.add_argument("--tls-key", default=None, help="Client private key for mTLS.")
    args = parser.parse_args(argv)

    targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    if not targets:
        parser.error("--targets must specify at least one host:port")
    for t in targets:
        parse_host_port(t)

    password = args.password if args.password else None

    if args.once:
        sys.stdout.write(
            collect_exposition(
                targets,
                args.timeout,
                password,
                args.tls_ca,
                args.tls_cert,
                args.tls_key,
            )
        )
        sys.stdout.flush()
        return 0

    lhost, lport = parse_host_port(args.listen)
    handler = make_handler(
        targets,
        args.timeout,
        password,
        args.tls_ca,
        args.tls_cert,
        args.tls_key,
    )
    server = ReusableThreadingHTTPServer((lhost, lport), handler)

    def _stop(_signum, _frame):
        raise SystemExit(0)

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    try:
        server.serve_forever()
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
